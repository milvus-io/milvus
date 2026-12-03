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
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
)

type limiterMock struct {
	checkErr          error
	limit             bool
	rate              float64
	quotaStates       []milvuspb.QuotaState
	quotaStateReasons []commonpb.ErrorCode
}

func (l *limiterMock) Check(dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	if l.checkErr != nil {
		return l.checkErr
	}
	if l.rate == 0 {
		return merr.ErrServiceQuotaExceeded
	}
	if l.limit {
		return merr.ErrServiceRateLimit
	}
	return nil
}

func (l *limiterMock) Alloc(ctx context.Context, dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	return l.Check(dbID, collectionIDToPartIDs, rt, n)
}

func TestRateLimitInterceptor(t *testing.T) {
	t.Run("test getRequestInfo", func(t *testing.T) {
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil)
		mockCache.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&partitionInfo{
			Name:                "p1",
			PartitionID:         10,
			CreatedTimestamp:    10001,
			CreatedUtcTimestamp: 10002,
		}, nil)
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil)
		database, col2part, rt, size, err := GetRequestInfo(context.Background(), mockCache, &milvuspb.InsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Size(&milvuspb.InsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}), size)
		assert.Equal(t, internalpb.RateType_DMLInsert, rt)
		assert.Equal(t, database, int64(100))
		assert.True(t, len(col2part) == 1)
		assert.Equal(t, int64(10), col2part[1][0])

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.UpsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Size(&milvuspb.InsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}), size)
		assert.Equal(t, internalpb.RateType_DMLInsert, rt)
		assert.Equal(t, database, int64(100))
		assert.True(t, len(col2part) == 1)
		assert.Equal(t, int64(10), col2part[1][0])

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.DeleteRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Size(&milvuspb.DeleteRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}), size)
		assert.Equal(t, internalpb.RateType_DMLDelete, rt)
		assert.Equal(t, database, int64(100))
		assert.True(t, len(col2part) == 1)
		assert.Equal(t, int64(10), col2part[1][0])

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.ImportRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Size(&milvuspb.ImportRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}), size)
		assert.Equal(t, internalpb.RateType_DMLBulkLoad, rt)
		assert.Equal(t, database, int64(100))
		assert.True(t, len(col2part) == 1)
		assert.Equal(t, int64(10), col2part[1][0])

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.SearchRequest{
			Nq: 5,
			PartitionNames: []string{
				"p1",
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, 5, size)
		assert.Equal(t, internalpb.RateType_DQLSearch, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 1, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.QueryRequest{
			CollectionName: "foo",
			PartitionNames: []string{
				"p1",
			},
			DbName: "db1",
		})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DQLQuery, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 1, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.CreateCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLCollection, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.LoadCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLCollection, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.ReleaseCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLCollection, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.DropCollectionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLCollection, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.CreatePartitionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLPartition, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.LoadPartitionsRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLPartition, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.ReleasePartitionsRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLPartition, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.DropPartitionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLPartition, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.CreateIndexRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLIndex, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.DropIndexRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLIndex, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))
		assert.Equal(t, 0, len(col2part[1]))

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.FlushRequest{
			CollectionNames: []string{
				"col1",
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLFlush, rt)
		assert.Equal(t, database, int64(100))
		assert.Equal(t, 1, len(col2part))

		database, _, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.ManualCompactionRequest{})
		assert.NoError(t, err)
		assert.Equal(t, 1, size)
		assert.Equal(t, internalpb.RateType_DDLCompaction, rt)
		assert.Equal(t, database, int64(100))

		_, _, _, _, err = GetRequestInfo(context.Background(), mockCache, nil)
		assert.Error(t, err)

		_, _, _, _, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.CalcDistanceRequest{})
		assert.NoError(t, err)
	})

	t.Run("namespace partition mode request info", func(t *testing.T) {
		namespace := "tenant_partition"
		schema := &schemapb.CollectionSchema{
			EnableNamespace: true,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition},
			},
		}
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Times(4)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Times(4)
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(mustNewSchemaInfo(schema), nil).Times(4)
		mockCache.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, namespace).Return(&partitionInfo{
			Name:                namespace,
			PartitionID:         20,
			CreatedTimestamp:    10001,
			CreatedUtcTimestamp: 10002,
		}, nil).Times(4)
		database, col2part, rt, _, err := GetRequestInfo(context.Background(), mockCache, &milvuspb.InsertRequest{
			CollectionName: "foo",
			DbName:         "db1",
			Namespace:      &namespace,
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(100), database)
		assert.Equal(t, internalpb.RateType_DMLInsert, rt)
		assert.Equal(t, []int64{20}, col2part[1])

		database, col2part, rt, _, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.DeleteRequest{
			CollectionName: "foo",
			DbName:         "db1",
			Namespace:      &namespace,
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(100), database)
		assert.Equal(t, internalpb.RateType_DMLDelete, rt)
		assert.Equal(t, []int64{20}, col2part[1])

		database, col2part, rt, size, err := GetRequestInfo(context.Background(), mockCache, &milvuspb.SearchRequest{
			CollectionName: "foo",
			DbName:         "db1",
			Nq:             5,
			Namespace:      &namespace,
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(100), database)
		assert.Equal(t, internalpb.RateType_DQLSearch, rt)
		assert.Equal(t, 5, size)
		assert.Equal(t, []int64{20}, col2part[1])

		database, col2part, rt, size, err = GetRequestInfo(context.Background(), mockCache, &milvuspb.HybridSearchRequest{
			CollectionName: "foo",
			DbName:         "db1",
			Namespace:      &namespace,
			Requests: []*milvuspb.SearchRequest{
				{Nq: 2},
				{Nq: 3},
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(100), database)
		assert.Equal(t, internalpb.RateType_DQLSearch, rt)
		assert.Equal(t, 5, size)
		assert.Equal(t, []int64{20}, col2part[1])
	})

	t.Run("test GetFailedResponse", func(t *testing.T) {
		testGetFailedResponse := func(req interface{}, rt internalpb.RateType, err error, fullMethod string) {
			rsp := GetFailedResponse(req, err)
			assert.NotNil(t, rsp)
		}

		testGetFailedResponse(&milvuspb.DeleteRequest{}, internalpb.RateType_DMLDelete, merr.ErrServiceQuotaExceeded, "delete")
		testGetFailedResponse(&milvuspb.UpsertRequest{}, internalpb.RateType_DMLInsert, merr.ErrServiceQuotaExceeded, "upsert")
		testGetFailedResponse(&milvuspb.ImportRequest{}, internalpb.RateType_DMLBulkLoad, merr.ErrServiceMemoryLimitExceeded, "import")
		importResponse, ok := GetFailedResponse(&internalpb.ImportRequest{}, merr.ErrServiceQuotaExceeded).(*internalpb.ImportResponse)
		require.True(t, ok)
		assert.ErrorIs(t, merr.Error(importResponse.GetStatus()), merr.ErrServiceQuotaExceeded)
		testGetFailedResponse(&milvuspb.SearchRequest{}, internalpb.RateType_DQLSearch, merr.ErrServiceDiskLimitExceeded, "search")
		testGetFailedResponse(&milvuspb.QueryRequest{}, internalpb.RateType_DQLQuery, merr.ErrServiceQuotaExceeded, "query")
		testGetFailedResponse(&milvuspb.CreateCollectionRequest{}, internalpb.RateType_DDLCollection, merr.ErrServiceRateLimit, "createCollection")
		assert.NotNil(t, GetFailedResponse(&milvuspb.RestoreExternalSnapshotRequest{}, merr.ErrServiceRateLimit))
		assert.NotNil(t, GetFailedResponse(&milvuspb.ExportSnapshotRequest{}, merr.ErrServiceRateLimit))
		testGetFailedResponse(&milvuspb.FlushRequest{}, internalpb.RateType_DDLFlush, merr.ErrServiceRateLimit, "flush")
		testGetFailedResponse(&milvuspb.ManualCompactionRequest{}, internalpb.RateType_DDLCompaction, merr.ErrServiceRateLimit, "compaction")
		testGetFailedResponse(&milvuspb.AddFileResourceRequest{}, internalpb.RateType_DDLCollection, merr.ErrServiceRateLimit, "addFileResource")
		testGetFailedResponse(&milvuspb.RemoveFileResourceRequest{}, internalpb.RateType_DDLCollection, merr.ErrServiceRateLimit, "removeFileResource")

		// test illegal
		rsp := GetFailedResponse(&milvuspb.SearchResults{}, merr.OldCodeToMerr(commonpb.ErrorCode_UnexpectedError))
		assert.Nil(t, rsp)
		rsp = GetFailedResponse(nil, merr.OldCodeToMerr(commonpb.ErrorCode_UnexpectedError))
		assert.Nil(t, rsp)
	})

	t.Run("test RateLimitInterceptor", func(t *testing.T) {
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil)
		mockCache.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&partitionInfo{
			Name:                "p1",
			PartitionID:         10,
			CreatedTimestamp:    10001,
			CreatedUtcTimestamp: 10002,
		}, nil)
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil)
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{}, nil)

		limiter := limiterMock{rate: 100}
		handler := func(ctx context.Context, req interface{}) (interface{}, error) {
			return &milvuspb.MutationResult{
				Status: merr.Success(),
			}, nil
		}
		serverInfo := &grpc.UnaryServerInfo{FullMethod: "MockFullMethod"}

		limiter.limit = true
		interceptorFun := RateLimitInterceptorWithMetaCache(func() Cache { return mockCache }, &limiter)
		rsp, err := interceptorFun(context.Background(), &milvuspb.InsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}, serverInfo, handler)
		assert.Equal(t, commonpb.ErrorCode_RateLimit, rsp.(*milvuspb.MutationResult).GetStatus().GetErrorCode())
		assert.NoError(t, err)

		limiter.limit = false
		interceptorFun = RateLimitInterceptorWithMetaCache(func() Cache { return mockCache }, &limiter)
		rsp, err = interceptorFun(context.Background(), &milvuspb.InsertRequest{
			CollectionName: "foo",
			PartitionName:  "p1",
			DbName:         "db1",
		}, serverInfo, handler)
		assert.Equal(t, commonpb.ErrorCode_Success, rsp.(*milvuspb.MutationResult).GetStatus().GetErrorCode())
		assert.NoError(t, err)

		// test 0 rate, force deny
		limiter.rate = 0
		interceptorFun = RateLimitInterceptorWithMetaCache(func() Cache { return mockCache }, &limiter)
		// A force-deny check needs tokens; an empty protobuf request is exempt.
		request := &milvuspb.InsertRequest{DbName: "db1", CollectionName: "foo"}
		require.Positive(t, proto.Size(request))
		rsp, err = interceptorFun(context.Background(), request, serverInfo, handler)
		assert.Equal(t, commonpb.ErrorCode_ForceDeny, rsp.(*milvuspb.MutationResult).GetStatus().GetErrorCode())
		assert.NoError(t, err)
	})

	t.Run("request info fail", func(t *testing.T) {
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(nil, errors.New("mock error: get database info"))
		limiter := limiterMock{rate: 100}
		handler := func(ctx context.Context, req interface{}) (interface{}, error) {
			return &milvuspb.MutationResult{
				Status: merr.Success(),
			}, nil
		}
		serverInfo := &grpc.UnaryServerInfo{FullMethod: "MockFullMethod"}

		limiter.limit = true
		interceptorFun := RateLimitInterceptorWithMetaCache(func() Cache { return mockCache }, &limiter)
		rsp, err := interceptorFun(context.Background(), &milvuspb.InsertRequest{}, serverInfo, handler)
		assert.Equal(t, commonpb.ErrorCode_Success, rsp.(*milvuspb.MutationResult).GetStatus().GetErrorCode())
		assert.NoError(t, err)
	})
}

func TestRateLimitInterceptor_RegexpPartitionQuota(t *testing.T) {
	for _, param := range []*paramtable.ParamItem{
		&Params.QuotaConfig.QuotaAndLimitsEnabled,
		&Params.ProxyCfg.PartitionNameRegexp,
	} {
		originalValue := param.GetValue()
		require.NoError(t, Params.Save(param.Key, "true"))
		t.Cleanup(func() { assert.NoError(t, Params.Save(param.Key, originalValue)) })
	}

	const dbID, collectionID, firstPartitionID, secondPartitionID int64 = 100, 10, 20, 21
	ctx := context.Background()
	cache := NewMockCache(t)
	cache.EXPECT().GetDatabaseInfo(ctx, "db1").Return(&databaseInfo{DBID: dbID}, nil)
	cache.EXPECT().GetCollectionID(ctx, "db1", "foo").Return(collectionID, nil)
	cache.EXPECT().GetPartitions(ctx, "db1", "foo").Return(map[string]int64{
		"p1": firstPartitionID,
		"p2": secondPartitionID,
		"p3": 22,
	}, nil)

	req := &milvuspb.SearchRequest{
		DbName:         "db1",
		CollectionName: "foo",
		PartitionNames: []string{"p[12]", "p2"},
		Nq:             1,
	}
	gotDBID, collections, rateType, tokens, err := GetRequestInfo(ctx, cache, req)
	require.NoError(t, err)
	assert.Equal(t, dbID, gotDBID)
	assert.ElementsMatch(t, []int64{firstPartitionID, secondPartitionID}, collections[collectionID])
	assert.Equal(t, internalpb.RateType_DQLSearch, rateType)
	assert.Equal(t, 1, tokens)

	limiter := NewSimpleLimiter(0, 0)
	partition := limiter.rateLimiter.GetOrCreatePartitionLimiters(
		dbID, collectionID, secondPartitionID, newDatabaseLimiter, newCollectionLimiters, newPartitionLimiters)
	partition.GetLimiters().Insert(rateType, ratelimitutil.NewLimiter(0, 0))
	interceptor := RateLimitInterceptorWithMetaCache(func() Cache { return cache }, limiter)
	response, err := interceptor(ctx, req, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
		t.Fatal("search must be rejected by the matched partition's quota")
		return nil, nil
	})
	require.NoError(t, err)
	result, ok := response.(*milvuspb.SearchResults)
	require.True(t, ok)
	assert.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrServiceQuotaExceeded)
}

func TestExecuteDQLRateLimitInterceptorNormalizesLimiterErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"invalid argument", status.Error(codes.InvalidArgument, "invalid quota request"), merr.ErrParameterInvalid},
		{"deadline", status.Error(codes.DeadlineExceeded, "quota timed out"), context.DeadlineExceeded},
		{"canceled", status.Error(codes.Canceled, "quota canceled"), context.Canceled},
		{"milvus rate limit", merr.ErrServiceRateLimit, merr.ErrServiceRateLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cache := NewMockCache(t)
			cache.EXPECT().GetDatabaseInfo(ctx, "db1").Return(&databaseInfo{DBID: 100}, nil)
			cache.EXPECT().GetCollectionID(ctx, "db1", "foo").Return(int64(10), nil)
			interceptor := ExecuteDQLRateLimitInterceptor(func() Cache { return cache }, &limiterMock{checkErr: tc.err})
			response, err := interceptor(ctx, &milvuspb.SearchRequest{
				DbName: "db1", CollectionName: "foo", Nq: 1,
			}, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
				t.Fatal("search must not run after a quota failure")
				return nil, nil
			})
			require.NoError(t, err)
			result, ok := response.(*milvuspb.SearchResults)
			require.True(t, ok)
			require.Equal(t, merr.Code(tc.want), result.GetStatus().GetCode())
			require.Equal(t, merr.GetErrorType(tc.want) == merr.InputError, result.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey] == "true")
		})
	}
}

func TestGetRequestInfo_ImportQuota(t *testing.T) {
	ctx := context.Background()
	cache := NewMockCache(t)
	cache.EXPECT().GetDatabaseInfo(ctx, "db1").Return(&databaseInfo{DBID: 100}, nil)
	cache.EXPECT().GetCollectionID(ctx, "db1", "collection").Return(int64(10), nil)
	cache.EXPECT().GetPartitionInfo(ctx, "db1", "collection", "partition").Return(&partitionInfo{PartitionID: 20}, nil)

	skip := &commonpb.KeyValuePair{Key: importutilv2.SkipDQC, Value: "true"}
	backup := &commonpb.KeyValuePair{Key: importutilv2.BackupFlag, Value: "true"}
	l0 := &commonpb.KeyValuePair{Key: importutilv2.L0Import, Value: "true"}
	for _, tc := range []struct {
		name    string
		options []*commonpb.KeyValuePair
		exempt  bool
	}{
		{name: "normal import"},
		{name: "skip alone", options: []*commonpb.KeyValuePair{skip}},
		{name: "backup alone", options: []*commonpb.KeyValuePair{backup}},
		{name: "backup with skip", options: []*commonpb.KeyValuePair{backup, skip}, exempt: true},
		{name: "L0 with skip", options: []*commonpb.KeyValuePair{l0, skip}, exempt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, req := range []proto.Message{
				&milvuspb.ImportRequest{
					DbName: "db1", CollectionName: "collection", PartitionName: "partition",
					Files: []string{"one.parquet", "two.parquet"}, Options: tc.options,
				},
				&internalpb.ImportRequest{
					DbName: "db1", CollectionName: "collection", PartitionName: "partition",
					Files: []*internalpb.ImportFile{
						{Paths: []string{"one.parquet"}},
						{Paths: []string{"two.parquet"}},
					},
					Options: tc.options,
				},
			} {
				dbID, collections, rateType, tokens, err := GetRequestInfo(ctx, cache, req)
				require.NoError(t, err)
				assert.EqualValues(t, 100, dbID)
				assert.Equal(t, map[int64][]int64{10: {20}}, collections)
				assert.Equal(t, internalpb.RateType_DMLBulkLoad, rateType)
				if tc.exempt {
					assert.Zero(t, tokens)
				} else {
					assert.Equal(t, proto.Size(req), tokens)
				}
			}
		})
	}
}

func TestRateLimitInterceptor_ZeroTokenRequestsBypassLimiter(t *testing.T) {
	quotaConfig := &Params.QuotaConfig.QuotaAndLimitsEnabled
	originalValue := quotaConfig.GetValue()
	require.NoError(t, Params.Save(quotaConfig.Key, "true"))
	t.Cleanup(func() { _ = Params.Save(quotaConfig.Key, originalValue) })

	limiter := NewSimpleLimiter(0, 0)
	limiter.rateLimiter.GetRootLimiters().GetLimiters().Insert(
		internalpb.RateType_DDLCollection, ratelimitutil.NewLimiter(0, 0))
	require.ErrorIs(t, limiter.Check(util.InvalidDBID, nil, internalpb.RateType_DDLCollection, 1), merr.ErrServiceQuotaExceeded)
	check := mockey.Mock((*SimpleLimiter).Check).Return(merr.ErrServiceQuotaExceeded).Build()
	defer check.UnPatch()

	// These requests must not resolve collection or database metadata for quotas.
	metaCache := &MetaCache{}
	getDatabase := mockey.Mock((*MetaCache).GetDatabaseInfo).Return(nil, merr.ErrServiceNotReady).Build()
	defer getDatabase.UnPatch()
	getCollection := mockey.Mock((*MetaCache).GetCollectionID).Return(int64(0), merr.ErrServiceNotReady).Build()
	defer getCollection.UnPatch()
	warn := mockey.Mock(mlog.RatedWarn).Return().Build()
	defer warn.UnPatch()
	interceptor := RateLimitInterceptorWithMetaCache(func() Cache { return metaCache }, limiter)
	testCases := []struct {
		name    string
		request proto.Message
	}{
		{"create", &milvuspb.CreateSnapshotRequest{DbName: "db1", CollectionName: "source", Name: "snapshot"}},
		{"drop", &milvuspb.DropSnapshotRequest{DbName: "db1", CollectionName: "source", Name: "snapshot"}},
		{"pin", &milvuspb.PinSnapshotDataRequest{DbName: "db1", CollectionName: "source", Name: "snapshot"}},
		{"unpin", &milvuspb.UnpinSnapshotDataRequest{PinId: 1}},
		{"export", &milvuspb.ExportSnapshotRequest{DbName: "db1", CollectionName: "source", Name: "snapshot", TargetS3Path: "s3://bucket/export-root"}},
		{"restore", &milvuspb.RestoreSnapshotRequest{DbName: "source_db", CollectionName: "source", Name: "snapshot", TargetDbName: "target_db", TargetCollectionName: "target"}},
		{"restore without target database", &milvuspb.RestoreSnapshotRequest{DbName: "source_db", CollectionName: "source", Name: "snapshot", TargetCollectionName: "target"}},
		{"external restore", &milvuspb.RestoreExternalSnapshotRequest{DbName: "target_db", TargetCollectionName: "target", SnapshotMetadataUri: "s3://bucket/export-root/snapshots/100/metadata/1.json"}},
		{"list file resources", &milvuspb.ListFileResourcesRequest{}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dbID, collections, _, tokens, err := GetRequestInfo(ctx, metaCache, tc.request)
			require.NoError(t, err)
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Empty(t, collections)
			assert.Zero(t, tokens)
			nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
			before := make(map[string]float64)
			for _, status := range []string{metrics.TotalLabel, metrics.SuccessLabel, metrics.FailLabel} {
				before[status] = testutil.ToFloat64(metrics.ProxyRateLimitReqCount.WithLabelValues(nodeID, internalpb.RateType_DDLCollection.String(), status))
			}

			want := merr.Success()
			handlerCalled := false
			resp, err := interceptor(ctx, tc.request, &grpc.UnaryServerInfo{},
				func(_ context.Context, request interface{}) (interface{}, error) {
					handlerCalled = true
					assert.Same(t, tc.request, request)
					return want, nil
				})
			require.NoError(t, err)
			assert.True(t, handlerCalled)
			assert.Same(t, want, resp)
			assert.Zero(t, check.Times(), "zero-token requests must not call the limiter")
			assert.Zero(t, getDatabase.Times(), "zero-token requests must not resolve database metadata")
			assert.Zero(t, getCollection.Times(), "zero-token requests must not resolve collection metadata")
			assert.Zero(t, warn.Times(), "supported exempt requests must not emit an unsupported-request warning")
			for status, value := range before {
				assert.Equal(t, value, testutil.ToFloat64(metrics.ProxyRateLimitReqCount.WithLabelValues(nodeID, internalpb.RateType_DDLCollection.String(), status)), status)
			}
		})
	}
}

func TestGetInfo(t *testing.T) {
	mockCache := NewMockCache(t)
	ctx := context.Background()

	t.Run("fail to get database", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(nil, errors.New("mock error: get database info")).Times(5)
		{
			_, _, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionName:  "p1",
			})
			assert.Error(t, err)
		}
		{
			_, _, err := getCollectionAndPartitionIDs(ctx, mockCache, &milvuspb.SearchRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionNames: []string{"p1"},
			})
			assert.Error(t, err)
		}
		{
			_, _, _, _, err := GetRequestInfo(ctx, mockCache, &milvuspb.FlushRequest{
				DbName: "foo",
			})
			assert.Error(t, err)
		}
		{
			_, _, _, _, err := GetRequestInfo(ctx, mockCache, &milvuspb.ManualCompactionRequest{})
			assert.Error(t, err)
		}
		{
			dbID, collectionIDInfos := getCollectionID(mockCache, &milvuspb.CreateCollectionRequest{})
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Equal(t, 0, len(collectionIDInfos))
		}
	})

	t.Run("fail to get collection", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Times(3)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(0), errors.New("mock error: get collection id")).Times(3)
		{
			_, _, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionName:  "p1",
			})
			assert.Error(t, err)
		}
		{
			_, _, err := getCollectionAndPartitionIDs(ctx, mockCache, &milvuspb.SearchRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionNames: []string{"p1"},
			})
			assert.Error(t, err)
		}
		{
			_, _, _, _, err := GetRequestInfo(ctx, mockCache, &milvuspb.FlushRequest{
				DbName:          "foo",
				CollectionNames: []string{"coo"},
			})
			assert.Error(t, err)
		}
	})

	t.Run("fail to get collection schema", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Once()
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Once()
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("mock error")).Once()

		_, _, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
			DbName:         "foo",
			CollectionName: "coo",
		})
		assert.Error(t, err)
	})

	t.Run("partition key mode", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Once()
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Once()
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{
			HasPartitionKeyField: true,
		}, nil).Once()

		db, col2par, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
			DbName:         "foo",
			CollectionName: "coo",
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(100), db)
		assert.NotNil(t, col2par[1])
		assert.Equal(t, 0, len(col2par[1]))
	})

	t.Run("fail to get partition", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Twice()
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Twice()
		mockCache.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("mock error: get partition info")).Twice()
		{
			_, _, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionName:  "p1",
			})
			assert.Error(t, err)
		}
		{
			_, _, err := getCollectionAndPartitionIDs(ctx, mockCache, &milvuspb.SearchRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionNames: []string{"p1"},
			})
			assert.Error(t, err)
		}
	})

	t.Run("success", func(t *testing.T) {
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{
			DBID:             100,
			CreatedTimestamp: 1,
		}, nil).Times(3)
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(&schemaInfo{}, nil).Times(1)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(10), nil).Times(3)
		mockCache.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&partitionInfo{
			Name:        "p1",
			PartitionID: 100,
		}, nil).Times(3)
		{
			db, col2par, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionName:  "p1",
			})
			assert.NoError(t, err)
			assert.Equal(t, int64(100), db)
			assert.NotNil(t, col2par[10])
			assert.Equal(t, int64(100), col2par[10][0])
		}
		{
			db, col2par, err := getCollectionAndPartitionID(ctx, mockCache, &milvuspb.InsertRequest{
				DbName:         "foo",
				CollectionName: "coo",
			})
			assert.NoError(t, err)
			assert.Equal(t, int64(100), db)
			assert.NotNil(t, col2par[10])
			assert.Equal(t, int64(100), col2par[10][0])
		}
		{
			db, col2par, err := getCollectionAndPartitionIDs(ctx, mockCache, &milvuspb.SearchRequest{
				DbName:         "foo",
				CollectionName: "coo",
				PartitionNames: []string{"p1"},
			})
			assert.NoError(t, err)
			assert.Equal(t, int64(100), db)
			assert.NotNil(t, col2par[10])
			assert.Equal(t, int64(100), col2par[10][0])
		}
	})

	t.Run("get db request info", func(t *testing.T) {
		{
			dbID, collectionInfos, rateType, cost, err := GetRequestInfo(ctx, mockCache, &milvuspb.CreateDatabaseRequest{
				DbName: "foo",
			})
			assert.NoError(t, err)
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Equal(t, 0, len(collectionInfos))
			assert.Equal(t, internalpb.RateType_DDLDB, rateType)
			assert.Equal(t, 1, cost)
		}
		{
			dbID, collectionInfos, rateType, cost, err := GetRequestInfo(ctx, mockCache, &milvuspb.DropDatabaseRequest{
				DbName: "foo",
			})
			assert.NoError(t, err)
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Equal(t, 0, len(collectionInfos))
			assert.Equal(t, internalpb.RateType_DDLDB, rateType)
			assert.Equal(t, 1, cost)
		}
		{
			dbID, collectionInfos, rateType, cost, err := GetRequestInfo(ctx, mockCache, &milvuspb.AlterDatabaseRequest{
				DbName: "foo",
			})
			assert.NoError(t, err)
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Equal(t, 0, len(collectionInfos))
			assert.Equal(t, internalpb.RateType_DDLDB, rateType)
			assert.Equal(t, 1, cost)
		}
	})

	t.Run("get file resource request info", func(t *testing.T) {
		requests := []proto.Message{
			&milvuspb.AddFileResourceRequest{},
			&milvuspb.RemoveFileResourceRequest{},
		}
		for _, request := range requests {
			dbID, collectionInfos, rateType, cost, err := GetRequestInfo(ctx, mockCache, request)
			assert.NoError(t, err)
			assert.Equal(t, util.InvalidDBID, dbID)
			assert.Empty(t, collectionInfos)
			assert.Equal(t, internalpb.RateType_DDLCollection, rateType)
			assert.Equal(t, 1, cost)
		}

		dbID, collectionInfos, _, cost, err := GetRequestInfo(ctx, mockCache, &milvuspb.ListFileResourcesRequest{})
		assert.NoError(t, err)
		assert.Equal(t, util.InvalidDBID, dbID)
		assert.Empty(t, collectionInfos)
		assert.Zero(t, cost)
	})
}
