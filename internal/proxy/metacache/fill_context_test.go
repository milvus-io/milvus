package metacache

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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	for _, kind := range []string{"collection", "partition-describe", "partition-show", "database"} {
		t.Run(kind, func(t *testing.T) {
			key := paramtable.Get().ProxyCfg.MetaCacheFillTimeout.Key
			paramtable.Get().Save(key, "60")
			defer paramtable.Get().Reset(key)
			root := mocks.NewMockMixCoordClient(t)
			cache, err := NewMetaCache(root)
			require.NoError(t, err)
			defer cache.Close()

			// An RWMutex waiter inside a synctest bubble prevents its clock
			// from advancing. Run the invalidation on the real scheduler.
			startInvalidation, invalidated := make(chan struct{}), make(chan struct{})
			go func() {
				select {
				case <-startInvalidation:
					cache.RemoveDatabaseInfo(context.Background(), "db")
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
				fillDone := make(chan error, 1)
				switch kind {
				case "collection":
					root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
							return nil, park(ctx)
						})
					go func() {
						_, err := cache.GetCollectionID(ctx, "db", "c")
						fillDone <- err
					}()
				case "partition-describe", "partition-show":
					described := cachePartitionTestCollection(t, cache)
					describe := root.EXPECT().DescribeCollection(mock.Anything, mock.Anything)
					if kind == "partition-describe" {
						describe.RunAndReturn(func(ctx context.Context, _ *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
							return nil, park(ctx)
						})
					} else {
						describe.Return(described, nil)
						root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
							func(ctx context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
								return nil, park(ctx)
							})
					}
					go func() {
						_, err := cache.GetPartitionInfos(ctx, "db", "c")
						fillDone <- err
					}()
				case "database":
					root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *rootcoordpb.DescribeDatabaseRequest, _ ...grpc.CallOption) (*rootcoordpb.DescribeDatabaseResponse, error) {
							return nil, park(ctx)
						})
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
				time.Sleep(time.Minute)
				select {
				case err := <-fillDone:
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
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

func TestMetaCachePartitionFillSharesDeadline(t *testing.T) {
	// Initialize the parameter table outside the bubble, before it starts its file watcher.
	param := &paramtable.Get().ProxyCfg.MetaCacheFillTimeout
	paramtable.Get().Save(param.Key, "60")
	defer paramtable.Get().Reset(param.Key)
	synctest.Test(t, func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()
		described := cachePartitionTestCollection(t, cache)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				time.Sleep(20 * time.Second)
				return described, nil
			}).Once()
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}).Once()
		results := make(chan error, 2)
		lookup := func() {
			_, err := cache.GetPartitionInfos(context.Background(), "db", "c")
			results <- err
		}
		started := time.Now()
		go lookup()
		synctest.Wait()
		time.Sleep(30 * time.Second)
		go lookup()
		synctest.Wait()
		for range 2 {
			require.ErrorIs(t, <-results, merr.ErrServiceUnavailable)
			require.Equal(t, time.Minute, time.Since(started))
		}
		require.Empty(t, cache.partitionCache)
	})
}

// Seed the collection cache so GetPartitionInfos starts with the partition miss.
func cachePartitionTestCollection(t *testing.T, cache *MetaCache) *milvuspb.DescribeCollectionResponse {
	t.Helper()
	described := &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), DbName: "db", CollectionID: 1,
		Schema: &schemapb.CollectionSchema{
			Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		},
	}
	schema, err := NewSchemaInfo(described.Schema)
	require.NoError(t, err)
	cache.collections[1] = &CollectionInfo{CollID: 1, DBName: "db", Schema: schema}
	cache.nameIdx["db"] = map[string]int64{"c": 1}
	return described
}
