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

package proxy

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v2/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func TestMetaCacheFillDeadline(t *testing.T) {
	param := &paramtable.Get().ProxyCfg.MetaCacheFillTimeout
	for _, value := range []string{"0", "-1", "invalid"} {
		t.Run(value, func(t *testing.T) {
			paramtable.Get().Save(param.Key, value)
			defer paramtable.Get().Reset(param.Key)
			require.Equal(t, param.DefaultValue, param.GetValue())
		})
	}

	ctx, cancel := context.WithTimeoutCause(t.Context(), 0, errFillTimeout)
	defer cancel()
	for _, err := range []error{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "coordinator call timed out")} {
		failure := fillError(ctx, err)
		require.ErrorIs(t, failure, err)
		wire := merr.Status(failure)
		require.Equal(t, merr.Code(merr.ErrServiceUnavailable), wire.GetCode())
		require.True(t, wire.GetRetriable())
	}

	notFound := merr.WrapErrCollectionNotFound("c")
	require.Equal(t, notFound, fillError(ctx, notFound))
	parent, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	fill, stopFill := newFillContext(parent)
	defer stopFill()
	require.Equal(t, context.DeadlineExceeded, fillError(fill, fill.Err()))
}

func TestMetaCacheFillTimeoutReleasesBlockedInvalidation(t *testing.T) {
	for _, kind := range []string{"collection-by-name", "collection-by-id", "collection-show-partitions", "database"} {
		t.Run(kind, func(t *testing.T) {
			key := paramtable.Get().ProxyCfg.MetaCacheFillTimeout.Key
			paramtable.Get().Save(key, "60")
			defer paramtable.Get().Reset(key)
			root := mocks.NewMockMixCoordClient(t)
			cache, err := NewMetaCache(root)
			require.NoError(t, err)

			// An RWMutex waiter inside a synctest bubble prevents its clock
			// from advancing. Run the invalidation on the real scheduler.
			startInvalidation, invalidated := make(chan struct{}), make(chan struct{})
			go func() {
				select {
				case <-startInvalidation:
					switch kind {
					case "collection-by-id":
						cache.RemoveCollectionsByID(context.Background(), 100, 1, false)
					case "collection-by-name", "collection-show-partitions":
						cache.RemoveCollection(context.Background(), "db", "c", 1)
					}
				case <-t.Context().Done():
				}
				close(invalidated)
			}()
			writerWatchdog := time.NewTimer(5 * time.Second)
			defer writerWatchdog.Stop()

			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				started, abort := make(chan struct{}), make(chan struct{})
				defer close(abort)
				park := func(ctx context.Context) error {
					close(started)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-abort:
						return context.Canceled
					}
				}
				describeResp := &milvuspb.DescribeCollectionResponse{
					Status:       merr.Success(),
					CollectionID: 100,
					DbName:       "db",
					Schema: &schemapb.CollectionSchema{
						Name: "c",
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						},
					},
				}

				fillDone := make(chan error, 1)
				switch kind {
				case "collection-by-name":
					root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
							return nil, park(ctx)
						}).Once()
					go func() {
						_, err := cache.GetCollectionID(ctx, "db", "c")
						fillDone <- err
					}()
				case "collection-by-id":
					root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
							return nil, park(ctx)
						}).Once()
					go func() {
						_, err := cache.GetCollectionName(ctx, "db", 100)
						fillDone <- err
					}()
				case "collection-show-partitions":
					var describeDeadline time.Time
					root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
							var ok bool
							describeDeadline, ok = ctx.Deadline()
							require.True(t, ok)
							return describeResp, nil
						}).Once()
					root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
							showDeadline, ok := ctx.Deadline()
							require.True(t, ok)
							require.Equal(t, describeDeadline, showDeadline, "DescribeCollection and ShowPartitions must share one fill deadline")
							return nil, park(ctx)
						}).Once()
					go func() {
						_, err := cache.GetCollectionID(ctx, "db", "c")
						fillDone <- err
					}()
				case "database":
					root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *rootcoordpb.DescribeDatabaseRequest, _ ...grpc.CallOption) (*rootcoordpb.DescribeDatabaseResponse, error) {
							return nil, park(ctx)
						}).Once()
					go func() {
						_, err := cache.GetDatabaseInfo(ctx, "db")
						fillDone <- err
					}()
				}

				select {
				case <-started:
				case err := <-fillDone:
					t.Fatalf("fill returned before reaching %s RPC: %v", kind, err)
				case <-time.After(time.Minute):
					t.Fatal("fill did not reach RPC")
				}

				if kind != "database" {
					if cache.fillMu.TryLock() {
						cache.fillMu.Unlock()
						t.Fatal("fill released its read lock while the RPC was parked")
					}
					close(startInvalidation)
					// The parked fill holds a read lock. A second reader can only
					// be turned away once the invalidation writer is queued.
					for cache.fillMu.TryRLock() {
						cache.fillMu.RUnlock()
						select {
						case <-invalidated:
							t.Fatal("invalidation bypassed the parked fill")
						case <-writerWatchdog.C:
							t.Fatal("invalidation did not queue for the write lock")
						default:
							runtime.Gosched()
						}
					}
				} else {
					close(startInvalidation)
				}

				time.Sleep(time.Minute)
				select {
				case err := <-fillDone:
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
					require.True(t, merr.Status(err).GetRetriable())
				case <-time.After(time.Second):
					t.Fatal("fill did not return at its deadline")
				}
			})

			select {
			case <-invalidated:
			case <-time.After(5 * time.Second):
				t.Fatal("invalidation stayed blocked after the fill returned")
			}
		})
	}
}
