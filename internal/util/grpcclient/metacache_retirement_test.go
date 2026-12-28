//go:build dynamic && test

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

package grpcclient_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMetaCacheFillDuringConnectionRetirement(t *testing.T) {
	key := paramtable.Get().ProxyCfg.MetaCacheFillTimeout.Key
	paramtable.Get().Save(key, "60")
	defer paramtable.Get().Reset(key)
	conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	root := mocks.NewMockMixCoordClient(t)
	cache, err := metacache.NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// A mutex wait outside the bubble lets the fill's clock advance.
	invalidate, invalidated := make(chan struct{}), make(chan struct{})
	go func() {
		select {
		case <-invalidate:
			cache.RemoveDatabaseInfo(context.Background(), "db")
		case <-t.Context().Done():
		}
		close(invalidated)
	}()
	watchdog := time.NewTimer(5 * time.Second)
	defer watchdog.Stop()
	synctest.Test(t, func(t *testing.T) {
		base, retire := grpcclient.PendingDialForTest(conn)
		entered := make(chan struct{})
		root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ *rootcoordpb.DescribeDatabaseRequest, _ ...grpc.CallOption) (*rootcoordpb.DescribeDatabaseResponse, error) {
				close(entered)
				_, err := base.Call(ctx, func(client grpcclient.GrpcComponent) (any, error) {
					if client == nil { // The already retired connection.
						return nil, grpc.ErrClientConnClosing
					}
					<-ctx.Done()
					return nil, ctx.Err()
				})
				return nil, err
			}).Once()
		filled := make(chan error, 1)
		start := time.Now()
		go func() {
			_, err := cache.GetDatabaseInfo(context.Background(), "db")
			filled <- err
		}()
		<-entered
		synctest.Wait() // The fill is waiting for the shared dial.
		release := make(chan struct{})
		defer close(release)
		retire(t, release)
		close(invalidate)
		require.ErrorIs(t, <-filled, merr.ErrServiceUnavailable)
		require.Equal(t, time.Minute, time.Since(start))
		select {
		case <-invalidated:
			require.NotEqual(t, connectivity.Shutdown, conn.GetState(), "the old RPC still holds its connection")
		case <-watchdog.C:
			t.Fatal("invalidation waited for the old RPC")
		}
	})
	require.Equal(t, connectivity.Shutdown, conn.GetState(), "retirement must close the connection after the old RPC returns")
}
