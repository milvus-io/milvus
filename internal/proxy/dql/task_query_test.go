// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Exercise real preprocessing: Strong and ordinary queries honor schema fences,
// while iterator continuations and Search requery retain their own snapshots.
func TestQueryTaskPreExecuteSnapshotFences(t *testing.T) {
	for _, scenario := range []struct {
		name                               string
		guarantee, wantMvcc, wantGuarantee uint64
		iterator, requery                  bool
	}{
		{name: "strong_first_read", wantGuarantee: 300},
		{name: "ordinary_customized", guarantee: 400, wantGuarantee: 400},
		{name: "iterator_continuation", guarantee: 150, iterator: true, wantMvcc: 150, wantGuarantee: 150},
		{name: "search_requery", requery: true, wantGuarantee: 300},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			schema := createTestSchema()
			patch := func(target any, values ...any) {
				m := mockTest(t, target, values...)
				t.Cleanup(func() { m.UnPatch() })
			}
			patch((*metacache.MetaCache).GetCollectionID, int64(1001), nil)
			patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema, UpdateTimestamp: 300}, nil)
			patch((*metacache.MetaCache).GetCollectionSchema, schema, nil)
			patch(IsPartitionKeyMode, false, nil)
			patch(GetPartitionIDs, []int64{1}, nil)
			ctx := context.Background()
			task := &QueryTask{
				baseTask:        baseTask{MetaCache: newTestCache()},
				ctx:             ctx,
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
				request:         &milvuspb.QueryRequest{CollectionName: "test_collection", Expr: "id in [1]", OutputFields: []string{"id"}, GuaranteeTimestamp: scenario.guarantee},
				reQuery:         scenario.requery,
			}
			if scenario.guarantee > 0 {
				task.request.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
			}
			if scenario.iterator {
				task.request.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			}
			if scenario.requery {
				task.channelsMvcc = map[string]Timestamp{"ch0": 80}
			}
			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, scenario.wantMvcc, task.GetMvccTimestamp())
			require.Equal(t, scenario.wantGuarantee, task.GetGuaranteeTimestamp())
			if scenario.requery {
				require.EqualValues(t, 80, task.channelsMvcc["ch0"])
			}
		})
	}
}

func TestQueryShardCollectsOnlySuccessfulSnapshots(t *testing.T) {
	type queryClientTarget struct{ types.QueryNodeClient }
	qn := &queryClientTarget{}
	patch := mockey.Mock((*queryClientTarget).Query).To(
		func(_ *queryClientTarget, ctx context.Context, req *querypb.QueryRequest, _ ...grpc.CallOption) (*internalpb.RetrieveResults, error) {
			channel := req.GetDmlChannels()[0]
			if channel == "not_leader" {
				return &internalpb.RetrieveResults{Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_NotShardLeader}, MvccTimestamp: 999}, nil
			}
			if channel == "rpc_error" {
				return nil, merr.WrapErrServiceUnavailable("rpc unavailable")
			}
			if channel == "overridden" {
				require.EqualValues(t, 50, req.Req.MvccTimestamp)
				require.EqualValues(t, 50, req.Req.GuaranteeTimestamp)
			}
			if channel == "failed" {
				return &internalpb.RetrieveResults{Status: merr.Status(merr.WrapErrServiceUnavailableMsg("not ready")), MvccTimestamp: 999}, nil
			}
			return &internalpb.RetrieveResults{Status: merr.Success(), MvccTimestamp: uint64(len(channel) + 70)}, nil
		}).Build()
	defer patch.UnPatch()
	type lbTarget struct{ shardclient.LBPolicy }
	lb := &lbTarget{}
	patchCost := mockTest(t, (*lbTarget).UpdateCostMetrics)
	defer patchCost.UnPatch()
	type managerTarget struct{ shardclient.ShardClientMgr }
	manager := &managerTarget{}
	patchInvalidate := mockTest(t, (*managerTarget).InvalidateShardLeaderCache)
	defer patchInvalidate.UnPatch()
	task := &QueryTask{
		shardclientMgr:     manager,
		RetrieveRequest:    &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
		resultBuf:          typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
		actualChannelsMvcc: typeutil.NewConcurrentMap[string, uint64](),
		lb:                 lb,
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errCh <- task.queryShard(context.Background(), 1, qn, fmt.Sprintf("ch%d", i))
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	for i := 0; i < 32; i++ {
		channel := fmt.Sprintf("ch%d", i)
		ts, ok := task.actualChannelsMvcc.Get(channel)
		require.True(t, ok)
		require.EqualValues(t, len(channel)+70, ts)
	}

	for _, channel := range []string{"failed", "not_leader", "rpc_error"} {
		require.Error(t, task.queryShard(context.Background(), 1, qn, channel))
		_, ok := task.actualChannelsMvcc.Get(channel)
		require.False(t, ok)
	}
	task.channelsMvcc = map[string]Timestamp{"overridden": 50}
	require.NoError(t, task.queryShard(context.Background(), 1, qn, "overridden"))
	task.fastSkip = true
	require.NoError(t, task.queryShard(context.Background(), 1, qn, "skipped"))
	_, ok := task.actualChannelsMvcc.Get("skipped")
	require.False(t, ok)
}

func TestQueryTaskPreExecuteUsesStrongVisibility(t *testing.T) {
	const (
		collectionID = int64(100)
		partitionID  = int64(200)
	)
	beginTime := time.Unix(1_700_000_000, 0)
	queryUpdateTime := beginTime.Add(time.Second)
	schedulerTime := beginTime.Add(2 * time.Second)
	schedulerTS := tsoutil.ComposeTSByTime(schedulerTime)
	collectionTTL := time.Hour

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	})
	collectionInfo := &collectionInfo{
		CollID:        collectionID,
		Schema:        schema,
		CollectionTTL: uint64(collectionTTL),
	}
	metaCache := newTestCache()
	collectionIDMocker := mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	defer collectionIDMocker.UnPatch()
	collectionInfoMocker := mockTest(t, (*metacache.MetaCache).GetCollectionInfo, collectionInfo, nil)
	defer collectionInfoMocker.UnPatch()
	collectionSchemaMocker := mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	defer collectionSchemaMocker.UnPatch()
	partitionsMocker := mockey.Mock((*metacache.MetaCache).GetPartitions).Return(map[string]UniqueID{
		paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): partitionID,
	}, nil).Build()
	defer partitionsMocker.UnPatch()

	for _, tc := range []struct {
		name          string
		updateTime    time.Time
		guaranteeTime time.Time
	}{
		{name: "query timestamp", updateTime: queryUpdateTime, guaranteeTime: schedulerTime},
		{name: "newer schema", updateTime: schedulerTime.Add(time.Second), guaranteeTime: schedulerTime.Add(time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collectionInfo.UpdateTimestamp = tsoutil.ComposeTSByTime(tc.updateTime)
			ctx := context.Background()
			task := &QueryTask{
				baseTask:  baseTask{MetaCache: metaCache},
				Condition: NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{
					Base: &commonpb.MsgBase{},
				},
				ctx: ctx,
				request: &milvuspb.QueryRequest{
					Base:               &commonpb.MsgBase{},
					DbName:             "default",
					CollectionName:     "test_collection",
					Expr:               "id in [1]",
					OutputFields:       []string{"id"},
					ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
					GuaranteeTimestamp: 0,
				},
			}
			require.NoError(t, task.OnEnqueue())
			require.False(t, task.CanSkipAllocTimestamp())
			task.SetTs(schedulerTS)

			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, commonpb.ConsistencyLevel_Strong, task.GetConsistencyLevel())
			require.Equal(t, tsoutil.ComposeTSByTime(tc.guaranteeTime), task.GetGuaranteeTimestamp())
			// Strong Query uses its own timestamp plus the metadata fence, leaving
			// MVCC selection to QueryNode. TTL clocks follow normal preprocessing.
			require.Zero(t, task.GetMvccTimestamp())
			require.Equal(t, uint64(tc.guaranteeTime.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
			require.Equal(t, tsoutil.ComposeTSByTime(schedulerTime.Add(-collectionTTL)), task.GetCollectionTtlTimestamps())
		})
	}
}

func TestQueryTask_all(t *testing.T) {
	var (
		ctx = context.TODO()

		qn = getQueryNodeClient()

		collectionName = t.Name() + funcutil.GenRandomStr()

		expr   = fmt.Sprintf("%s > 0", testInt64Field)
		hitNum = 10
	)

	qn.EXPECT().GetComponentStates(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()

	mgr := shardclient.NewMockShardClientManager(t)
	mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(qn, nil).Maybe()
	mgr.EXPECT().GetShardLeaderList(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{"mock_qn"}, nil).Maybe()
	mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]shardclient.NodeInfo{
		{NodeID: 1, Address: "mock_qn", Serviceable: true},
	}, nil).Maybe()
	mgr.EXPECT().InvalidateShardLeaderCache(mock.Anything).Return().Maybe()
	lb := shardclient.NewLBPolicyImpl(mgr)

	cache := newTestCache()

	fieldName2Types := map[string]schemapb.DataType{
		testBoolField:     schemapb.DataType_Bool,
		testInt32Field:    schemapb.DataType_Int32,
		testInt64Field:    schemapb.DataType_Int64,
		testFloatField:    schemapb.DataType_Float,
		testDoubleField:   schemapb.DataType_Double,
		testFloatVecField: schemapb.DataType_FloatVector,
	}
	if enableMultipleVectorFields {
		fieldName2Types[testBinaryVecField] = schemapb.DataType_BinaryVector
	}

	schema := constructCollectionSchemaByDataType(collectionName, fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	collectionID := int64(1000)

	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schemaInfo, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{
		CollID: collectionID,
		Schema: schemaInfo,
	}, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	t.Run("test query task parameters", func(t *testing.T) {
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
				},
			},

			lb:             lb,
			shardclientMgr: mgr,
		}

		assert.NoError(t, task.OnEnqueue())

		// test query task with timeout
		ctx1, cancel1 := context.WithTimeout(ctx, 10*time.Second)
		defer cancel1()
		// before preExecute
		assert.Equal(t, typeutil.ZeroTimestamp, task.TimeoutTimestamp)
		task.ctx = ctx1
		assert.NoError(t, task.PreExecute(ctx))

		{
			task.mustUsePartitionKey = true
			err := task.PreExecute(ctx)
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			task.mustUsePartitionKey = false
		}

		// after preExecute
		assert.Greater(t, task.TimeoutTimestamp, typeutil.ZeroTimestamp)

		// check reduce_stop_for_best
		assert.Equal(t, false, task.GetReduceStopForBest())
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   ReduceStopForBestKey,
			Value: "trxxxx",
		})
		assert.Error(t, task.PreExecute(ctx))
		task.request.QueryParams = task.request.QueryParams[0 : len(task.request.QueryParams)-1]

		// check parse collection id
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "trxxxx",
		})
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		task.request.QueryParams = task.request.QueryParams[0 : len(task.request.QueryParams)-1]

		// check collection id consistency
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   LimitKey,
			Value: "11",
		})
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "8080",
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		task.request.QueryParams = make([]*commonpb.KeyValuePair, 0)

		result1 := &internalpb.RetrieveResults{
			Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_RetrieveResult},
			Status: merr.Success(),
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: testutils.GenerateInt64Array(hitNum)},
				},
			},
		}

		outputFieldIDs := make([]UniqueID, 0, len(fieldName2Types))
		for i := 0; i < len(fieldName2Types); i++ {
			outputFieldIDs = append(outputFieldIDs, int64(common.StartOfUserFieldID+i))
		}
		task.OutputFieldsId = outputFieldIDs
		for fieldName, dataType := range fieldName2Types {
			result1.FieldsData = append(result1.FieldsData, generateFieldData(dataType, fieldName, hitNum))
		}
		result1.FieldsData = append(result1.FieldsData, generateFieldData(schemapb.DataType_Int64, common.TimeStampFieldName, hitNum))
		task.OutputFieldsId = append(task.OutputFieldsId, common.TimeStampField)
		task.ctx = ctx
		resetUnaryQueryMock := func() {
			qn.ExpectedCalls = nil
			qn.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
			qn.EXPECT().QueryReduceStream(mock.Anything).Return(nil, status.Error(codes.Unimplemented, "unary mock")).Maybe()
		}
		resetUnaryQueryMock()
		qn.EXPECT().Query(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		assert.Error(t, task.Execute(ctx))

		resetUnaryQueryMock()
		qn.EXPECT().Query(mock.Anything, mock.Anything).Return(&internalpb.RetrieveResults{
			Status: merr.Status(merr.ErrChannelNotAvailable),
		}, nil)
		err = task.Execute(ctx)
		assert.ErrorIs(t, err, merr.ErrChannelNotAvailable)

		resetUnaryQueryMock()
		qn.EXPECT().Query(mock.Anything, mock.Anything).Return(&internalpb.RetrieveResults{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
			},
		}, nil)
		assert.Error(t, task.Execute(ctx))

		resetUnaryQueryMock()
		qn.EXPECT().Query(mock.Anything, mock.Anything).Return(result1, nil)
		assert.NoError(t, task.Execute(ctx))

		task.queryParams = &queryParams{
			limit:  100,
			offset: 100,
		}
		assert.NoError(t, task.PostExecute(ctx))

		for i := 0; i < len(task.result.FieldsData); i++ {
			assert.NotEqual(t, task.result.FieldsData[i].FieldId, common.TimeStampField)
		}
	})

	t.Run("test query for iterator", func(t *testing.T) {
		qt := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   IteratorField,
						Value: "True",
					},
				},
			},

			lb:             lb,
			shardclientMgr: mgr,
			resultBuf:      &typeutil.ConcurrentSet[*internalpb.RetrieveResults]{},
		}
		// simulate scheduler enqueue task
		enqueTs := uint64(10000)
		qt.SetTs(enqueTs)
		qtErr := qt.PreExecute(context.TODO())
		assert.Nil(t, qtErr)
		assert.True(t, qt.queryParams.isIterator)
		qt.resultBuf.Insert(&internalpb.RetrieveResults{})
		qtErr = qt.PostExecute(context.TODO())
		assert.Nil(t, qtErr)
		// after first page, sessionTs is set
		assert.True(t, qt.result.GetSessionTs() > 0)

		// next page query task
		qt = &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   IteratorField,
						Value: "True",
					},
				},
				GuaranteeTimestamp: enqueTs,
			},

			lb:             lb,
			shardclientMgr: mgr,
			resultBuf:      &typeutil.ConcurrentSet[*internalpb.RetrieveResults]{},
		}
		qtErr = qt.PreExecute(context.TODO())
		assert.Nil(t, qtErr)
		assert.True(t, qt.queryParams.isIterator)
		// from the second page, the mvccTs is set to the sessionTs init in the first page
		assert.Equal(t, enqueTs, qt.GetMvccTimestamp())
	})

	t.Run("test count(*) with aggregation validation rules", func(t *testing.T) {
		// Test cases for the two validation rule fixes:
		// 1. Aggregation queries exempt from "empty expression needs limit" check (#47326)
		// 2. count(*) pagination only blocked when no GROUP BY (#47326)

		makeTask := func(exprStr string, outputFields []string, limitValue int64, groupByField string) *QueryTask {
			queryParams := []*commonpb.KeyValuePair{
				{Key: IgnoreGrowingKey, Value: "false"},
			}
			if limitValue > 0 {
				queryParams = append(queryParams, &commonpb.KeyValuePair{
					Key:   LimitKey,
					Value: fmt.Sprintf("%d", limitValue),
				})
			}
			if groupByField != "" {
				queryParams = append(queryParams, &commonpb.KeyValuePair{
					Key:   GroupByFieldsKey,
					Value: groupByField,
				})
			}
			task := &QueryTask{
				baseTask:  baseTask{MetaCache: cache},
				Condition: NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{
					QueryLabel: "query",
					Base: &commonpb.MsgBase{
						MsgType:  commonpb.MsgType_Retrieve,
						SourceID: paramtable.GetNodeID(),
					},
					CollectionID:   collectionID,
					OutputFieldsId: make([]int64, 0),
				},
				ctx: ctx,
				result: &milvuspb.QueryResults{
					Status:     merr.Success(),
					FieldsData: []*schemapb.FieldData{},
				},
				request: &milvuspb.QueryRequest{
					Base: &commonpb.MsgBase{
						MsgType:  commonpb.MsgType_Retrieve,
						SourceID: paramtable.GetNodeID(),
					},
					CollectionName: collectionName,
					Expr:           exprStr,
					OutputFields:   outputFields,
					QueryParams:    queryParams,
				},

				lb:             lb,
				shardclientMgr: mgr,
			}
			task.OnEnqueue()
			return task
		}

		// Case 1: count(*) + GROUP BY + limit → should PASS
		{
			task := makeTask(
				expr,
				[]string{testInt64Field, "count(*)"},
				100,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "count(*) with GROUP BY and limit should be allowed")
		}

		// Case 2: count(*) + GROUP BY + no limit → should PASS
		{
			task := makeTask(
				expr,
				[]string{testInt64Field, "count(*)"},
				0,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "count(*) with GROUP BY and no limit should be allowed")
		}

		// Case 3: count(*) + no GROUP BY + limit → should FAIL
		{
			task := makeTask(
				expr,
				[]string{"count(*)"},
				100,
				"",
			)
			err := task.PreExecute(ctx)
			assert.Error(t, err, "count(*) without GROUP BY with limit should fail")
			assert.Contains(t, err.Error(), "count entities with pagination is not allowed")
		}

		// Case 4: aggregation + empty expr + no limit → should PASS
		{
			task := makeTask(
				"",
				[]string{testInt64Field, "count(*)"},
				0,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "aggregation with empty expr and no limit should be allowed")
		}

		// Case 5: non-aggregation + empty expr + no limit → should FAIL
		{
			task := makeTask(
				"",
				[]string{testInt64Field},
				0,
				"",
			)
			err := task.PreExecute(ctx)
			assert.Error(t, err, "non-aggregation with empty expr and no limit should fail")
			assert.Contains(t, err.Error(), "empty expression should be used with limit")
		}
	})

	t.Run("test order by without limit", func(t *testing.T) {
		// ORDER BY without explicit limit should fail with an error
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   OrderByFieldsKey,
						Value: testInt64Field + ":asc",
					},
					// No limit specified
				},
			},

			lb:             lb,
			shardclientMgr: mgr,
		}
		assert.NoError(t, task.OnEnqueue())
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "ORDER BY requires explicit limit")
	})

	t.Run("test order by with limit succeeds", func(t *testing.T) {
		// ORDER BY with explicit limit should pass the validation
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   OrderByFieldsKey,
						Value: testInt64Field + ":asc",
					},
					{
						Key:   LimitKey,
						Value: "10",
					},
				},
			},

			lb:             lb,
			shardclientMgr: mgr,
		}
		assert.NoError(t, task.OnEnqueue())
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestTranslateOrderByFieldsCompletesGroupOrder(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64},
		{FieldID: 202, Name: "event_time", DataType: schemapb.DataType_Timestamptz},
	}}
	fields, err := translateOrderByFields(
		[]string{"region:desc:nulls_last"}, []int64{201, 202}, schema)
	require.NoError(t, err)
	require.Len(t, fields, 2)
	assert.Equal(t, int64(201), fields[0].GetFieldId())
	assert.False(t, fields[0].GetAscending())
	assert.False(t, fields[0].GetNullsFirst())
	assert.Equal(t, int64(202), fields[1].GetFieldId())
	assert.True(t, fields[1].GetAscending())
	assert.False(t, fields[1].GetNullsFirst())

	fields, err = translateOrderByFields(nil, []int64{201, 202}, schema)
	require.NoError(t, err)
	assert.Empty(t, fields)
}

func Test_translateToOutputFieldIDs(t *testing.T) {
	type testCases struct {
		name          string
		outputFields  []string
		schema        *schemapb.CollectionSchema
		expectedError bool
		expectedIDs   []int64
	}

	cases := []testCases{
		{
			name:         "empty output fields",
			outputFields: []string{},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "nil output fields",
			outputFields: nil,
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "full list",
			outputFields: []string{"ID", "Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100, 101},
		},
		{
			name:         "vector only",
			outputFields: []string{"Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{101, 100},
		},
		{
			name:         "with field not exist",
			outputFields: []string{"ID", "Vector", "Extra"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := translateToOutputFieldIDs(tc.outputFields, tc.schema)
			if tc.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				require.Equal(t, len(tc.expectedIDs), len(ids))
				for idx, expectedID := range tc.expectedIDs {
					assert.Equal(t, expectedID, ids[idx])
				}
			}
		})
	}
}

func TestTaskQuery_functions(t *testing.T) {
	t.Run("test parseQueryParams", func(t *testing.T) {
		tests := []struct {
			description string

			inKey   []string
			inValue []string

			expectErr bool
			outLimit  int64
			outOffset int64
		}{
			{"empty input", []string{}, []string{}, false, typeutil.Unlimited, 0},
			{"valid limit=1", []string{LimitKey}, []string{"1"}, false, 1, 0},
			{"valid limit=1, offset=2", []string{LimitKey, OffsetKey}, []string{"1", "2"}, false, 1, 2},
			{"valid no limit, offset=2", []string{OffsetKey}, []string{"2"}, false, typeutil.Unlimited, 0},
			{"invalid limit str", []string{LimitKey}, []string{"a"}, true, 0, 0},
			{"invalid limit zero", []string{LimitKey}, []string{"0"}, true, 0, 0},
			{"invalid limit negative", []string{LimitKey}, []string{"-1"}, true, 0, 0},
			{"invalid limit 16385", []string{LimitKey}, []string{"16385"}, true, 0, 0},
			{"invalid offset negative", []string{LimitKey, OffsetKey}, []string{"1", "-1"}, true, 0, 0},
			{"invalid offset 16385", []string{LimitKey, OffsetKey}, []string{"1", "16385"}, true, 0, 0},
			{"invalid limit=16384 offset=16384", []string{LimitKey, OffsetKey}, []string{"16384", "16384"}, true, 0, 0},
		}

		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				var inParams []*commonpb.KeyValuePair
				for i := range test.inKey {
					inParams = append(inParams, &commonpb.KeyValuePair{
						Key:   test.inKey[i],
						Value: test.inValue[i],
					})
				}
				ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
				if test.expectErr {
					assert.Error(t, err)
					assert.Empty(t, ret)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, test.outLimit, ret.limit)
					assert.Equal(t, test.outOffset, ret.offset)
				}
			})
		}
	})

	t.Run("test parseQueryParams for reduce type", func(t *testing.T) {
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrderForBest, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "TrueXXXX",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "TrueXXXXX",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			// when not setting iterator tag, ignore reduce_stop_for_best
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			// when not setting reduce_stop_for_best tag, reduce by keep results in order
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "False",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
	})

	t.Run("test parseQueryParams for query iterator cursor", func(t *testing.T) {
		params := []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err := parseQueryParams(params, false, schemapb.DataType_Int64)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		require.NotNil(t, ret.queryIteratorCursor.LastIntPk)
		assert.EqualValues(t, 7, ret.queryIteratorCursor.GetLastIntPk())
		assert.EqualValues(t, 2, ret.queryIteratorCursor.GetLastElementOffset())

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "pk-7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_VarChar)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		assert.Equal(t, "pk-7", ret.queryIteratorCursor.GetLastStrPk())

		params = []*commonpb.KeyValuePair{
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "-1"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)
	})

	t.Run("test parseQueryIteratorCursor", func(t *testing.T) {
		tests := []struct {
			name          string
			params        []*commonpb.KeyValuePair
			isIterator    bool
			pkDataType    schemapb.DataType
			wantNil       bool
			wantIntPK     int64
			checkIntPK    bool
			wantStrPK     string
			wantOffset    int64
			wantErrSubstr string
		}{
			{
				name:       "no cursor params",
				params:     nil,
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantNil:    true,
			},
			{
				name:       "int64 pk with zero offset",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "0"}},
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantIntPK:  7,
				checkIntPK: true,
				wantOffset: 0,
			},
			{
				name:       "varchar pk",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "pk-7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator: true,
				pkDataType: schemapb.DataType_VarChar,
				wantStrPK:  "pk-7",
				wantOffset: 2,
			},
			{
				name:          "cursor params require iterator",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    false,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "invalid query iterator cursor params",
			},
			{
				name:          "missing offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "missing pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "invalid offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "abc"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "negative offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "-1"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "invalid int64 pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "abc"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last primary key is invalid",
			},
			{
				name:          "unsupported pk type",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int32,
				wantErrSubstr: "unsupported primary key type",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				cursor, err := parseQueryIteratorCursor(test.params, test.isIterator, test.pkDataType)
				if test.wantErrSubstr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), test.wantErrSubstr)
					assert.Nil(t, cursor)
					return
				}
				require.NoError(t, err)
				if test.wantNil {
					assert.Nil(t, cursor)
					return
				}
				require.NotNil(t, cursor)
				assert.Equal(t, test.wantOffset, cursor.GetLastElementOffset())
				if test.checkIntPK {
					require.NotNil(t, cursor.LastIntPk)
					assert.Equal(t, test.wantIntPK, cursor.GetLastIntPk())
				}
				if test.wantStrPK != "" {
					require.NotNil(t, cursor.LastStrPk)
					assert.Equal(t, test.wantStrPK, cursor.GetLastStrPk())
				}
			})
		}
	})

	t.Run("test reduceRetrieveResults", func(t *testing.T) {
		const (
			Dim                  = 8
			Int64FieldName       = "Int64Field"
			FloatVectorFieldName = "FloatVectorField"
			Int64FieldID         = common.StartOfUserFieldID + 1
			FloatVectorFieldID   = common.StartOfUserFieldID + 2
		)
		Int64Array := []int64{11, 22}
		FloatVector := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0}

		var fieldDataArray1 []*schemapb.FieldData
		fieldDataArray1 = append(fieldDataArray1, getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, Int64Array[0:2], 1))
		fieldDataArray1 = append(fieldDataArray1, getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:16], Dim))

		var fieldDataArray2 []*schemapb.FieldData
		fieldDataArray2 = append(fieldDataArray2, getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, Int64Array[0:2], 1))
		fieldDataArray2 = append(fieldDataArray2, getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:16], Dim))

		t.Run("test nil results", func(t *testing.T) {
			ret, err := reduceRetrieveResults(context.Background(), nil, &queryParams{})
			assert.NoError(t, err)
			assert.Empty(t, ret.GetFieldsData())
		})

		t.Run("test merge", func(t *testing.T) {
			r1 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 3},
						},
					},
				},
				FieldsData: fieldDataArray1,
			}
			r2 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{2, 4},
						},
					},
				},
				FieldsData: fieldDataArray2,
			}

			resultFloat := []float32{
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
			}

			t.Run("test limited", func(t *testing.T) {
				tests := []struct {
					description string
					limit       int64
				}{
					{"limit 1", 1},
					{"limit 2", 2},
					{"limit 3", 3},
					{"limit 4", 4},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{r1, r2}, &queryParams{limit: test.limit})
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[0:test.limit], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[0:test.limit*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
						assert.NoError(t, err)
					})
				}
			})

			t.Run("test unLimited and maxOutputSize", func(t *testing.T) {
				paramtable.Get().Save(paramtable.Get().QuotaConfig.MaxOutputSize.Key, "1")

				ids := make([]int64, 100)
				offsets := make([]int64, 100)
				for i := range ids {
					ids[i] = int64(i)
					offsets[i] = int64(i)
				}
				fieldData := getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, ids, 1)

				result := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: ids,
							},
						},
					},
					FieldsData: []*schemapb.FieldData{fieldData},
				}

				_, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{result}, &queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				paramtable.Get().Save(paramtable.Get().QuotaConfig.MaxOutputSize.Key, "1104857600")
			})

			t.Run("test offset", func(t *testing.T) {
				tests := []struct {
					description string
					offset      int64
				}{
					{"offset 0", 0},
					{"offset 1", 1},
					{"offset 2", 2},
					{"offset 3", 3},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{r1, r2}, &queryParams{limit: 1, offset: test.offset})
						assert.NoError(t, err)
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[test.offset:test.offset+1], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[test.offset*Dim:(test.offset+1)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
					})
				}
			})

			t.Run("test stop reduce for best for limit", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = false
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 2, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 1, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 2, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))

				// we should get 6 result back in total, but only get 4, which means all the result should actually be part of result
				assert.Equal(t, []int64{11, 22, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for unlimited set", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = false
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11, 22, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for unlimited set amd offset", func(t *testing.T) {
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited, offset: 3, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
			t.Run("test iterator without setting reduce stop for best", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 1, reduceType: reduce.IReduceInOrder})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
		})

		t.Run("test SelectMinPK with pk equals MaxInt64 and firstInt true", func(t *testing.T) {
			// Test case to cover pk == minIntPK && firstInt condition in SelectMinPK
			// When the first int64 PK equals math.MaxInt64 (which equals initial minIntPK),
			// and firstInt is true, the condition firstInt || pk < minIntPK evaluates to true
			// This ensures the branch is taken even when pk == minIntPK
			const (
				Dim                  = 8
				Int64FieldName       = "Int64Field"
				FloatVectorFieldName = "FloatVectorField"
				Int64FieldID         = common.StartOfUserFieldID + 1
				FloatVectorFieldID   = common.StartOfUserFieldID + 2
			)
			maxInt64PK := int64(math.MaxInt64)
			FloatVector := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}
			fieldDataMaxPK := getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{maxInt64PK}, 1)
			vectorDataMaxPK := getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:8], Dim)

			// Create result with MaxInt64 as the first PK to trigger pk == minIntPK && firstInt condition
			// Only the first result has data with pk = maxInt64PK
			rMaxPK := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{maxInt64PK},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{fieldDataMaxPK, vectorDataMaxPK},
				HasMoreResult: false,
			}

			// Create a second result with no data (empty result)
			rEmpty := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{},
				HasMoreResult: false,
			}

			// Test with MaxInt64 first to ensure it's handled correctly when pk == minIntPK && firstInt
			// The reduced result should include the maxInt64PK result
			result, err := reduceRetrieveResults(context.Background(),
				[]*internalpb.RetrieveResults{rMaxPK, rEmpty},
				&queryParams{limit: typeutil.Unlimited})
			assert.NoError(t, err)
			assert.Equal(t, 2, len(result.GetFieldsData()))
			// Should include the maxInt64PK result
			assert.Equal(t, []int64{maxInt64PK}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
		})

		t.Run("test element-level reduce", func(t *testing.T) {
			// Helper to create element-level retrieve result
			makeElementLevelResult := func(pks []int64, elemIndices [][]int32) *internalpb.RetrieveResults {
				elemIdxList := make([]*internalpb.ElementIndices, len(elemIndices))
				for i, indices := range elemIndices {
					elemIdxList[i] = &internalpb.ElementIndices{Indices: indices}
				}
				return &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: pks},
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, pks, 1),
					},
					ElementLevel:   true,
					ElementIndices: elemIdxList,
				}
			}

			t.Run("basic element-level merge", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 4, len(result.GetElementIndices()))
				// Verify element_indices are converted to int64
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
				assert.Equal(t, []int64{2}, result.GetElementIndices()[2].GetIndices().GetData())
				assert.Equal(t, []int64{1, 2}, result.GetElementIndices()[3].GetIndices().GetData())
			})

			t.Run("element-level limit counts elements not docs", func(t *testing.T) {
				// doc1 has 3 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {0, 1}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Should get doc1 (3 elements) only
				assert.Equal(t, 1, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, int64(1), result.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])
				assert.Equal(t, 1, len(result.GetElementIndices()))
			})

			t.Run("element-level limit allows partial fill", func(t *testing.T) {
				// doc1 has 2 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1}, {0, 1}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Behavior: process docs while availableCount < limit
				// doc1 (2 elements): 0 < 3, process, count=2
				// doc2 (2 elements): 2 < 3, process, count=4
				// Both docs are included because the check is done before processing each doc
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
			})

			t.Run("element-level with offset", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0}, {1}, {2}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 2, offset: 1}) // skip 1 doc, get 2 docs
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, []int64{2, 3}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			})

			t.Run("element-level offset should skip by element count not doc count", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [0,1]
				//   pk=3: 1 element  [0]
				// Total: 6 elements
				//
				// Query: offset=3, limit=3
				// Correct (element-level offset):
				//   Skip 3 elements (all from pk=1) → return pk=2 (2 elem) + pk=3 (1 elem) = 3 elements
				// Bug (doc-level offset):
				//   Skip 3 docs (pk=1, pk=2, pk=3) → nothing left → empty result
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0, 1, 2}, {0, 1}, {0}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3, offset: 3})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{2, 3}, pks, "offset=3 should skip 3 elements (all of pk=1), returning pk=2 and pk=3")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset falls mid-document trims elements", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [3,4]
				// Total: 5 elements
				//
				// Query: offset=2, limit=10
				// offset=2 falls in the middle of pk=1 (which has 3 elements).
				// Should skip elements [0,1] of pk=1, keep element [2].
				// Result: pk=1 with trimmed indices [2], pk=2 with [3,4] → 3 elements total
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {3, 4}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 10, offset: 2})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2}, pks, "both docs should be present since offset lands mid-doc on pk=1")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				// pk=1: original [0,1,2], trimmed first 2 → [2]
				assert.Equal(t, []int64{2}, result.GetElementIndices()[0].GetIndices().GetData())
				// pk=2: unchanged [3,4]
				assert.Equal(t, []int64{3, 4}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset+limit pagination consistency", func(t *testing.T) {
				// Verify that two consecutive pages cover all elements without gap or overlap.
				// Doc layout (across 2 shards):
				//   shard0: pk=1 (2 elements [0,1]), pk=3 (1 element [0])
				//   shard1: pk=2 (3 elements [0,1,2]), pk=4 (2 elements [0,1])
				// Merged by PK: pk=1(2), pk=2(3), pk=3(1), pk=4(2) → total 8 elements
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})

				// Page 1: offset=0, limit=5 → first 5 elements
				page1, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 5, offset: 0})
				assert.NoError(t, err)
				page1PKs := page1.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Page 2: offset=5, limit=5 → next 3 elements (only 8 total)
				// Recreate results since cursors are consumed
				r1 = makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 = makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})
				page2, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 5, offset: 5})
				assert.NoError(t, err)
				page2PKs := page2.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Count total elements across both pages
				page1ElemCount := 0
				for _, ei := range page1.GetElementIndices() {
					page1ElemCount += len(ei.GetIndices().GetData())
				}
				page2ElemCount := 0
				for _, ei := range page2.GetElementIndices() {
					page2ElemCount += len(ei.GetIndices().GetData())
				}

				// The two pages together should cover exactly 8 elements total
				assert.Equal(t, 8, page1ElemCount+page2ElemCount,
					"page1 (%v, %d elems) + page2 (%v, %d elems) should cover all 8 elements",
					page1PKs, page1ElemCount, page2PKs, page2ElemCount)
			})

			t.Run("element-level validation: inconsistent flag", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r2 := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{2}},
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{2}, 1),
					},
					ElementLevel: false, // inconsistent
				}
				_, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "inconsistent element-level flag")
			})

			t.Run("element-level validation: mismatched element_indices length", func(t *testing.T) {
				r := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{1, 2}}, // 2 ids
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{1, 2}, 1),
					},
					ElementLevel: true,
					ElementIndices: []*internalpb.ElementIndices{
						{Indices: []int32{0}}, // only 1 element_indices, should be 2
					},
				}
				_, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "element_indices length")
			})

			t.Run("element-level type conversion", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1}, [][]int32{{0, 100, 200}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 1, len(result.GetElementIndices()))
				// Verify int32 -> int64 conversion
				indices := result.GetElementIndices()[0].GetIndices().GetData()
				assert.Equal(t, []int64{0, 100, 200}, indices)
			})

			t.Run("element-level with IReduceInOrderForBest", func(t *testing.T) {
				// 2 results from different segments, both have HasMoreResult=true
				// r1: PK=1 (2 elems), PK=3 (1 elem)
				// r2: PK=2 (3 elems), PK=4 (1 elem)
				// Merged order by PK: 1,2,3,4
				// IReduceInOrderForBest does not use input limit for elements
				// Stops when r1 drains after PK3 (ShouldStopWhenDrained=true)
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r1.HasMoreResult = true
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {1}})
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 4, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// IReduceInOrderForBest does not enforce element limit (ShouldUseInputLimit=false)
				// It stops when one result is drained (ShouldStopWhenDrained=true)
				// r1 drains after PK3, so result is {1, 2, 3}
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2, 3}, pks)
				assert.Equal(t, 3, len(result.GetElementIndices()))
			})

			t.Run("element-level with IReduceInOrderForBest drains one result", func(t *testing.T) {
				// r1 has no more (HasMoreResult=false), r2 has more (HasMoreResult=true)
				// drainResult only triggers when HasMoreResult=true, so r1 draining
				// does not stop the loop — it's safe to continue with r2's remaining PKs
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r1.HasMoreResult = false
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 10, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// r1 HasMoreResult=false, so drain does not trigger stop
				// All PKs are returned: 1, 2, 4
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2, 4}, pks)
				assert.Equal(t, 3, len(result.GetElementIndices()))
			})
		})
	})
}

func getFieldData(fieldName string, fieldID int64, fieldType schemapb.DataType, fieldValue interface{}, dim int64) *schemapb.FieldData {
	var fieldData *schemapb.FieldData
	switch fieldType {
	case schemapb.DataType_Bool:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Bool,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: fieldValue.([]bool),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Int32:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Int32,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: fieldValue.([]int32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Int64:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: fieldValue.([]int64),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Float:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Float,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{
						FloatData: &schemapb.FloatArray{
							Data: fieldValue.([]float32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Double:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Double,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_DoubleData{
						DoubleData: &schemapb.DoubleArray{
							Data: fieldValue.([]float64),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_VarChar:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_VarChar,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: fieldValue.([]string),
						},
					},
				},
			},
			FieldId: fieldID,
		}

	case schemapb.DataType_BinaryVector:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_BinaryVector,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: dim,
					Data: &schemapb.VectorField_BinaryVector{
						BinaryVector: fieldValue.([]byte),
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_FloatVector:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_FloatVector,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: dim,
					Data: &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{
							Data: fieldValue.([]float32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	default:
		mlog.Warn(context.TODO(), "not supported field type", mlog.String("fieldType", fieldType.String()))
	}

	return fieldData
}

func Test_filterSystemFields(t *testing.T) {
	outputFieldIDs := []UniqueID{common.RowIDField, common.TimeStampField, common.StartOfUserFieldID}
	filtered := filterSystemFields(outputFieldIDs)
	assert.ElementsMatch(t, []UniqueID{common.StartOfUserFieldID}, filtered)
}

func Test_createCntPlan(t *testing.T) {
	t.Run("plan without filter", func(t *testing.T) {
		plan, err := createCntPlan("", nil, nil)
		assert.NoError(t, err)
		assert.True(t, plan.GetQuery().GetIsCount())
		assert.Nil(t, plan.GetQuery().GetPredicates())
	})

	t.Run("invalid schema", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         "a",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
			},
		}
		schemaHelper, err := typeutil.CreateSchemaHelper(schema)
		require.NoError(t, err)
		plan, err := createCntPlan("a > 4", schemaHelper, nil)
		assert.NoError(t, err)
		assert.True(t, plan.GetQuery().GetIsCount())
		assert.NotNil(t, plan.GetQuery().GetPredicates())
	})
}

func Test_queryTask_createPlan(t *testing.T) {
	collSchema := newTestSchema()
	t.Run("query without expression", func(t *testing.T) {
		schema := mustNewSchemaInfo(collSchema)
		tsk := &QueryTask{
			request: &milvuspb.QueryRequest{
				OutputFields: []string{"Int64"},
			},
			schema: schema,
		}
		err := tsk.createPlan(context.TODO())
		assert.Error(t, err)
	})

	t.Run("invalid expression", func(t *testing.T) {
		schema := mustNewSchemaInfo(collSchema)

		tsk := &QueryTask{
			schema: schema,
			request: &milvuspb.QueryRequest{
				OutputFields: []string{"a"},
				Expr:         "b > 2",
			},
		}
		err := tsk.createPlan(context.TODO())
		assert.Error(t, err)
	})

	t.Run("invalid output fields", func(t *testing.T) {
		schema := mustNewSchemaInfo(collSchema)

		tsk := &QueryTask{
			schema: schema,
			request: &milvuspb.QueryRequest{
				OutputFields: []string{"b"},
				Expr:         "a > 2",
			},
		}
		err := tsk.createPlan(context.TODO())
		assert.Error(t, err)
	})
}

func TestQueryTask_IDs2Expr(t *testing.T) {
	fieldName := "pk"
	intIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{1, 2, 3, 4, 5},
			},
		},
	}
	stringIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: []string{"a", "b", "c"},
			},
		},
	}
	idExpr := IDs2Expr(fieldName, intIDs)
	expectIDExpr := "pk in [ 1, 2, 3, 4, 5 ]"
	assert.Equal(t, expectIDExpr, idExpr)

	strExpr := IDs2Expr(fieldName, stringIDs)
	expectStrExpr := "pk in [ \"a\", \"b\", \"c\" ]"
	assert.Equal(t, expectStrExpr, strExpr)
}

func TestQueryTask_CanSkipAllocTimestamp(t *testing.T) {
	dbName := "test_query"
	collName := "test_skip_alloc_timestamp"
	collID := UniqueID(111)
	mockMetaCache := newTestCache()

	t.Run("default consistency level", func(t *testing.T) {
		qt := &QueryTask{
			baseTask: baseTask{MetaCache: mockMetaCache},
			request: &milvuspb.QueryRequest{
				Base:                  nil,
				DbName:                dbName,
				CollectionName:        collName,
				UseDefaultConsistency: true,
			},
		}
		mockTest(t, (*metacache.MetaCache).GetCollectionID, collID, nil)
		// Sequential consistency-level responses: Eventually, Bounded, Strong.
		levels := []commonpb.ConsistencyLevel{
			commonpb.ConsistencyLevel_Eventually,
			commonpb.ConsistencyLevel_Bounded,
			commonpb.ConsistencyLevel_Strong,
		}
		idx := 0
		mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, _ string, _ int64) (*collectionInfo, error) {
			level := levels[idx]
			idx++
			return &collectionInfo{CollID: collID, ConsistencyLevel: level}, nil
		})

		skip := qt.CanSkipAllocTimestamp()
		assert.True(t, skip)

		skip = qt.CanSkipAllocTimestamp()
		assert.True(t, skip)

		skip = qt.CanSkipAllocTimestamp()
		assert.False(t, skip)
	})

	t.Run("request consistency level", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetCollectionInfo,
			&collectionInfo{
				CollID:           collID,
				ConsistencyLevel: commonpb.ConsistencyLevel_Eventually,
			}, nil)

		qt := &QueryTask{
			baseTask: baseTask{MetaCache: mockMetaCache},
			request: &milvuspb.QueryRequest{
				Base:                  nil,
				DbName:                dbName,
				CollectionName:        collName,
				UseDefaultConsistency: false,
				ConsistencyLevel:      commonpb.ConsistencyLevel_Eventually,
			},
		}

		skip := qt.CanSkipAllocTimestamp()
		assert.True(t, skip)

		qt.request.ConsistencyLevel = commonpb.ConsistencyLevel_Bounded
		skip = qt.CanSkipAllocTimestamp()
		assert.True(t, skip)

		qt.request.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
		skip = qt.CanSkipAllocTimestamp()
		assert.False(t, skip)
	})

	t.Run("legacy_guarantee_ts", func(t *testing.T) {
		qt := &QueryTask{
			baseTask: baseTask{MetaCache: mockMetaCache},
			request: &milvuspb.QueryRequest{
				Base:                  nil,
				DbName:                dbName,
				CollectionName:        collName,
				UseDefaultConsistency: false,
				ConsistencyLevel:      commonpb.ConsistencyLevel_Strong,
			},
		}

		skip := qt.CanSkipAllocTimestamp()
		assert.False(t, skip)

		qt.request.GuaranteeTimestamp = 1 // eventually
		skip = qt.CanSkipAllocTimestamp()
		assert.True(t, skip)

		qt.request.GuaranteeTimestamp = 2 // bounded
		skip = qt.CanSkipAllocTimestamp()
		assert.True(t, skip)
	})

	t.Run("failed", func(t *testing.T) {
		// GetCollectionInfo returns an error on the first call, then succeeds;
		// GetCollectionID errors on the second call.
		infoCalls := 0
		idCalls := 0
		mockTestTo(t, (*metacache.MetaCache).GetCollectionID, func(_ *metacache.MetaCache, _ context.Context, _, _ string) (int64, error) {
			idCalls++
			if idCalls >= 2 {
				return 0, errors.New("mock error")
			}
			return collID, nil
		})
		mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, _ string, _ int64) (*collectionInfo, error) {
			infoCalls++
			if infoCalls == 1 {
				return nil, errors.New("mock error")
			}
			return &collectionInfo{CollID: collID, ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}, nil
		})

		qt := &QueryTask{
			baseTask: baseTask{MetaCache: mockMetaCache},
			request: &milvuspb.QueryRequest{
				Base:                  nil,
				DbName:                dbName,
				CollectionName:        collName,
				UseDefaultConsistency: true,
				ConsistencyLevel:      commonpb.ConsistencyLevel_Eventually,
			},
		}

		skip := qt.CanSkipAllocTimestamp()
		assert.False(t, skip)

		skip = qt.CanSkipAllocTimestamp()
		assert.False(t, skip)

		qt2 := &QueryTask{
			baseTask: baseTask{MetaCache: mockMetaCache},
			request: &milvuspb.QueryRequest{
				Base:                  nil,
				DbName:                dbName,
				CollectionName:        collName,
				UseDefaultConsistency: false,
				ConsistencyLevel:      commonpb.ConsistencyLevel_Eventually,
			},
		}

		skip = qt2.CanSkipAllocTimestamp()
		assert.True(t, skip)
	})
}

type orderByTestStream struct {
	queryutil.ReduceStream
	first           *internalpb.RetrieveResults
	end             error
	drained, closed bool
}

func (s *orderByTestStream) Recv() (*internalpb.RetrieveResults, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		return first, nil
	}
	s.drained = true
	return nil, s.end
}

func (s *orderByTestStream) Close() error { s.closed = true; return nil }

func TestConsumeQueryStreamQuota(t *testing.T) {
	quota := &paramtable.Get().QuotaConfig.MaxOutputSize
	req := &internalpb.RetrieveRequest{Limit: typeutil.Unlimited}
	for _, chunkBytes := range []int64{1, 1024} {
		for _, cap := range []int{15, 16} {
			t.Run(fmt.Sprintf("chunk%d/quota%d", chunkBytes, cap), func(t *testing.T) {
				defer quota.SwapTempValue(quota.SwapTempValue(fmt.Sprint(cap)))
				var channels []queryutil.ReduceStream
				for _, id := range []int64{1, 2} {
					ids := &schemapb.IDs{}
					typeutil.AppendPKs(ids, id)
					channels = append(channels, &orderByTestStream{end: io.EOF, first: &internalpb.RetrieveResults{
						Status: merr.Success(), Ids: ids, FieldsData: []*schemapb.FieldData{
							getFieldData("value", 100, schemapb.DataType_Int64, []int64{id}, 1),
						},
					}})
				}
				stream := queryutil.NewOrderedReduceStream(req, nil, channels, false, chunkBytes)
				got, err := consumeQueryResultStream(t.Context(), stream, req, 0)
				if cap < 16 {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
					require.Nil(t, got)
				} else {
					require.NoError(t, err)
					require.Equal(t, []int64{1, 2}, got.GetIds().GetIntId().GetData())
					require.Equal(t, []int64{1, 2}, got.FieldsData[0].GetScalars().GetLongData().GetData())
				}
				for _, child := range channels {
					require.True(t, child.(*orderByTestStream).closed)
				}
			})
		}
	}
	t.Run("element indices count toward quota", func(t *testing.T) {
		defer quota.SwapTempValue(quota.SwapTempValue("8"))
		ids := &schemapb.IDs{}
		typeutil.AppendPKs(ids, int64(1))
		s := &orderByTestStream{end: io.EOF, first: &internalpb.RetrieveResults{
			Ids: ids, ElementLevel: true, ElementIndices: []*internalpb.ElementIndices{{Indices: []int32{1}}},
			FieldsData: []*schemapb.FieldData{getFieldData("value", 100, schemapb.DataType_Int64, []int64{1}, 1)},
		}}
		got, err := consumeQueryResultStream(t.Context(), s, req, 0)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Nil(t, got)
	})
	t.Run("aggregate columns with the same field ID", func(t *testing.T) {
		req := &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{
			{Op: planpb.AggregateOp_min, FieldId: 100}, {Op: planpb.AggregateOp_max, FieldId: 100},
		}}
		for _, cap := range []int{15, 16} {
			t.Run(fmt.Sprint(cap), func(t *testing.T) {
				defer quota.SwapTempValue(quota.SwapTempValue(fmt.Sprint(cap)))
				s := &orderByTestStream{end: io.EOF, first: &internalpb.RetrieveResults{
					FieldsData: []*schemapb.FieldData{
						getFieldData("min", 100, schemapb.DataType_Int64, []int64{3}, 1),
						getFieldData("max", 100, schemapb.DataType_Int64, []int64{7}, 1),
					},
				}}
				got, err := consumeQueryResultStream(t.Context(), s, req, 0)
				if cap < 16 {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.Nil(t, got)
				} else {
					require.NoError(t, err)
					require.Equal(t, []int64{3}, got.FieldsData[0].GetScalars().GetLongData().GetData())
					require.Equal(t, []int64{7}, got.FieldsData[1].GetScalars().GetLongData().GetData())
				}
			})
		}
	})
}

func TestConsumeOrderByStreamPastWindow(t *testing.T) {
	quota := &paramtable.Get().QuotaConfig.MaxOutputSize
	defer quota.SwapTempValue(quota.SwapTempValue("8")) // Only the retained int64 counts.
	req := &internalpb.RetrieveRequest{Limit: 1, OrderByFields: []*planpb.OrderByField{{FieldId: 100}}}
	for _, end := range []error{io.EOF, merr.ErrDataIntegrity} {
		s := &orderByTestStream{end: end, first: &internalpb.RetrieveResults{
			AllRetrieveCount: 3,
			Ids:              &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{8, 2}}}},
			FieldsData: []*schemapb.FieldData{{Type: schemapb.DataType_Int64, FieldId: 100, Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 15}}}},
			}}},
		}}
		result, err := consumeQueryResultStream(t.Context(), s, req, 0)
		require.True(t, s.drained)
		require.True(t, s.closed)
		if end != io.EOF {
			require.ErrorIs(t, err, end)
			require.Nil(t, result)
		} else {
			require.NoError(t, err)
			require.Equal(t, []int64{8}, result.GetIds().GetIntId().GetData())
			require.EqualValues(t, 3, result.GetAllRetrieveCount())
		}
	}
}

func TestConsumeQueryGroupByRetainsAllGroupsForOrderBy(t *testing.T) {
	makeChunk := func() *internalpb.RetrieveResults {
		return &internalpb.RetrieveResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				getFieldData("g", 100, schemapb.DataType_Int64, []int64{30, 10, 20}, 1),
			},
		}
	}
	t.Run("with_order_by_retains_all_groups", func(t *testing.T) {
		req := &internalpb.RetrieveRequest{
			Limit:           1,
			GroupByFieldIds: []int64{100},
			OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
		}
		s := &orderByTestStream{end: io.EOF, first: makeChunk()}
		got, err := consumeQueryResultStream(t.Context(), s, req, 0)
		require.NoError(t, err)
		require.True(t, s.drained)
		require.Equal(t, []int64{30, 10, 20}, got.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	})
	t.Run("without_order_by_caps_at_limit", func(t *testing.T) {
		req := &internalpb.RetrieveRequest{
			Limit:           2,
			GroupByFieldIds: []int64{100},
		}
		s := &orderByTestStream{end: io.EOF, first: makeChunk()}
		got, err := consumeQueryResultStream(t.Context(), s, req, 0)
		require.NoError(t, err)
		require.Equal(t, []int64{30, 10}, got.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	})
}

type multiChunkQueryStream struct {
	chunks []*internalpb.RetrieveResults
	index  int
	closed bool
}

func (s *multiChunkQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if s.index < len(s.chunks) {
		chunk := s.chunks[s.index]
		s.index++
		return chunk, nil
	}
	return nil, io.EOF
}

func (s *multiChunkQueryStream) Close() error { s.closed = true; return nil }
func (s *multiChunkQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, merr.ErrServiceUnimplemented
}

func TestConsumeQueryStreamReusesSingleChunkAndDetachesMultiChunk(t *testing.T) {
	t.Run("reuses_single_chunk_without_copy", func(t *testing.T) {
		chunk := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			FieldsData: []*schemapb.FieldData{
				getFieldData("v", 100, schemapb.DataType_Int64, []int64{10, 20}, 1),
			},
		}
		s := &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{chunk}}
		got, err := consumeQueryResultStream(t.Context(), s, &internalpb.RetrieveRequest{Limit: 4}, 0)
		require.NoError(t, err)
		require.Same(t, chunk, got)
		require.Same(t, chunk.FieldsData[0], got.FieldsData[0])
		require.True(t, s.closed)
	})

	t.Run("empty_metadata_chunk_then_reused_data_chunk", func(t *testing.T) {
		meta := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: 9, HasMoreResult: true}
		data := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3}}}},
			FieldsData: []*schemapb.FieldData{
				getFieldData("v", 100, schemapb.DataType_Int64, []int64{30}, 1),
			},
		}
		s := &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{meta, data}}
		got, err := consumeQueryResultStream(t.Context(), s, &internalpb.RetrieveRequest{Limit: 4}, 0)
		require.NoError(t, err)
		require.Same(t, meta, got)
		require.Same(t, data.FieldsData[0], got.FieldsData[0])
		require.EqualValues(t, 9, got.GetAllRetrieveCount())
		require.True(t, got.GetHasMoreResult())
	})

	t.Run("detaches_reused_first_chunk_from_shared_backing_slice", func(t *testing.T) {
		backingIDs := []int64{1, 2, 3, 4}
		backingVals := []int64{10, 20, 30, 40}
		chunk0 := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: backingIDs[0:2]}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: backingVals[0:2]}},
				}},
			}},
		}
		chunk1 := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: backingIDs[2:4]}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: backingVals[2:4]}},
				}},
			}},
		}
		s := &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{chunk0, chunk1}}
		got, err := consumeQueryResultStream(t.Context(), s, &internalpb.RetrieveRequest{Limit: 4}, 0)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2, 3, 4}, got.GetIds().GetIntId().GetData())
		require.Equal(t, []int64{10, 20, 30, 40}, got.GetFieldsData()[0].GetScalars().GetLongData().GetData())
		require.Equal(t, []int64{3, 4}, backingIDs[2:4])
		require.Equal(t, []int64{30, 40}, backingVals[2:4])
	})

	t.Run("quota_bytes_matches_append_field_data", func(t *testing.T) {
		sparseRow := typeutil.CreateSparseFloatRow([]uint32{0, 2}, []float32{1.0, 2.0})
		chunk := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			FieldsData: []*schemapb.FieldData{
				getFieldData("i64", 100, schemapb.DataType_Int64, []int64{1, 2}, 1),
				getFieldData("str", 101, schemapb.DataType_VarChar, []string{"hello", "world"}, 1),
				{
					FieldId: 102, Type: schemapb.DataType_FloatVector, ValidData: []bool{true, false},
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim: 2, ValidData: []bool{true, false},
						Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}},
					}},
				},
				{
					FieldId: 103, Type: schemapb.DataType_SparseFloatVector, ValidData: []bool{false, true},
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						ValidData: []bool{false, true},
						Data:      &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Contents: [][]byte{sparseRow}}},
					}},
				},
				{
					FieldId: 104, Type: schemapb.DataType_Mol,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_MolData{MolData: &schemapb.MolArray{Data: [][]byte{{0x01}, {0x02}}}},
					}},
				},
				{
					FieldId: 105, Type: schemapb.DataType_BinaryVector,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: [][]byte{{0x0a}, {0x0b}}}},
					}},
				},
			},
		}
		dst := &internalpb.RetrieveResults{
			Ids:        &schemapb.IDs{},
			FieldsData: typeutil.PrepareResultFieldData(chunk.FieldsData, 2),
		}
		_, appendBytes, err := appendQueryChunkRows(dst, chunk, 2, false, typeutil.Unlimited, 0, 0, 0, 1<<30, false)
		require.NoError(t, err)
		require.Equal(t, appendBytes, queryChunkQuotaBytes(chunk, 0, 2))
	})

	t.Run("offset_prefix_and_group_by_order_by_skip_quota", func(t *testing.T) {
		quota := &paramtable.Get().QuotaConfig.MaxOutputSize
		defer quota.SwapTempValue(quota.SwapTempValue("8")) // Fits 1 int64 row, not 3.

		// Single-Chunk reuse with offset=2, limit=3 (only 1 row past offset is charged).
		single := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
			FieldsData: []*schemapb.FieldData{
				getFieldData("v", 100, schemapb.DataType_Int64, []int64{10, 20, 30}, 1),
			},
		}
		got, err := consumeQueryResultStream(t.Context(), &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{single}}, &internalpb.RetrieveRequest{Limit: 3}, 2)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2, 3}, got.GetIds().GetIntId().GetData())

		// Multi-Chunk with offset=2, limit=3 (first 2 rows skipped, 3rd row fits in 8 bytes).
		c0 := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			FieldsData: []*schemapb.FieldData{getFieldData("v", 100, schemapb.DataType_Int64, []int64{10, 20}, 1)},
		}
		c1 := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3}}}},
			FieldsData: []*schemapb.FieldData{getFieldData("v", 100, schemapb.DataType_Int64, []int64{30}, 1)},
		}
		got, err = consumeQueryResultStream(t.Context(), &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{c0, c1}}, &internalpb.RetrieveRequest{Limit: 3}, 2)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2, 3}, got.GetIds().GetIntId().GetData())

		// GROUP BY + ORDER BY retains all unordered groups before PostExecute sorts/slices.
		groupReq := &internalpb.RetrieveRequest{
			Limit:           1,
			GroupByFieldIds: []int64{100},
			OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
		}
		groupChunk := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{getFieldData("g", 100, schemapb.DataType_Int64, []int64{30, 10, 20}, 1)},
		}
		got, err = consumeQueryResultStream(t.Context(), &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{groupChunk}}, groupReq, 0)
		require.NoError(t, err)
		require.Equal(t, []int64{30, 10, 20}, got.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	})

	t.Run("multi_chunk_preserves_mol_and_bytes_data", func(t *testing.T) {
		mk := func(id int64, mol, raw []byte) *internalpb.RetrieveResults {
			return &internalpb.RetrieveResults{
				Status: merr.Success(),
				Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}}},
				FieldsData: []*schemapb.FieldData{
					{
						FieldId: 100, Type: schemapb.DataType_Mol,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_MolData{MolData: &schemapb.MolArray{Data: [][]byte{mol}}},
						}},
					},
					{
						FieldId: 101, Type: schemapb.DataType_VarChar,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: [][]byte{raw}}},
						}},
					},
				},
			}
		}
		s := &multiChunkQueryStream{chunks: []*internalpb.RetrieveResults{mk(1, []byte("m1"), []byte("b1")), mk(2, []byte("m2"), []byte("b2"))}}
		got, err := consumeQueryResultStream(t.Context(), s, &internalpb.RetrieveRequest{Limit: 4}, 0)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("m1"), []byte("m2")}, got.GetFieldsData()[0].GetScalars().GetMolData().GetData())
		require.Equal(t, [][]byte{[]byte("b1"), []byte("b2")}, got.GetFieldsData()[1].GetScalars().GetBytesData().GetData())
	})
}

func noRawDataQueryTestSchema(mode string) *schemaInfo {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{
				FieldID: 101, Name: "vector", ExternalField: "source_vector", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
			{
				FieldID: 102, Name: "name", ExternalField: "source_name", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}},
			},
			{
				FieldID: 103, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: strconv.Itoa(common.SourceLocationMaxLength)}},
			},
			{FieldID: 104, Name: "metadata", ExternalField: "source_metadata", DataType: schemapb.DataType_JSON},
		},
	}
	if mode != "" {
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: mode}}
	}
	return mustNewSchemaInfo(schema)
}

func TestNoRawDataQueryProjection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    string
		output  []string
		wantIDs []int64
	}{
		{name: "default PK", mode: "true", wantIDs: []int64{100}},
		{name: "explicit PK", mode: "true", output: []string{common.VirtualPKFieldName}, wantIDs: []int64{100}},
		{name: "explicit locator", mode: "true", output: []string{common.SourceLocationFieldName}, wantIDs: []int64{100, 103}},
		{name: "both", mode: "true", output: []string{common.VirtualPKFieldName, common.SourceLocationFieldName}, wantIDs: []int64{100, 103}},
		{name: "wildcard", mode: "true", output: []string{"*"}},
		{name: "ordinary scalar", mode: "true", output: []string{"name"}},
		{name: "ordinary vector", mode: "true", output: []string{"vector"}},
		{name: "dynamic field", mode: "true", output: []string{common.MetaFieldName}},
		{name: "JSON path", mode: "true", output: []string{`metadata["nested"]`}},
		{name: "score", mode: "true", output: []string{"score"}},
		{name: "count star", mode: "true", output: []string{"count(*)"}},
		{name: "aggregate on primary key", mode: "true", output: []string{"count(" + common.VirtualPKFieldName + ")"}},
		{name: "mode absent", output: []string{common.SourceLocationFieldName, "name"}, wantIDs: []int64{100, 102, 103}},
		{name: "mode false", mode: "false", output: []string{common.SourceLocationFieldName, "name"}, wantIDs: []int64{100, 102, 103}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &QueryTask{
				RetrieveRequest: &internalpb.RetrieveRequest{},
				request:         &milvuspb.QueryRequest{OutputFields: tc.output},
				schema:          noRawDataQueryTestSchema(tc.mode),
				queryParams:     &queryParams{},
			}
			err := task.createPlan(context.Background())
			if tc.wantIDs == nil {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "no-raw-data mode")
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, append(tc.wantIDs, common.TimeStampField), task.plan.GetOutputFieldIds())
		})
	}
}

func TestNoRawDataQueryGrouping(t *testing.T) {
	task := &QueryTask{
		RetrieveRequest: &internalpb.RetrieveRequest{},
		request:         &milvuspb.QueryRequest{},
		schema:          noRawDataQueryTestSchema("true"),
		queryParams:     &queryParams{groupByFields: []string{"name"}},
	}
	err := task.createPlan(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "group by is not supported in no-raw-data mode")
}

func TestNoRawDataQueryOrderBy(t *testing.T) {
	for _, tc := range []struct {
		name, mode, field string
		wantID            int64
	}{
		{name: "locator", mode: "true", field: common.SourceLocationFieldName},
		{name: "ordinary dependency", mode: "true", field: "name", wantID: 102},
		{name: "same name ordinary", mode: "false", field: common.SourceLocationFieldName, wantID: 103},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &QueryTask{
				RetrieveRequest: &internalpb.RetrieveRequest{},
				request:         &milvuspb.QueryRequest{},
				schema:          noRawDataQueryTestSchema(tc.mode),
				queryParams:     &queryParams{orderByFields: []string{tc.field + ":desc"}},
			}
			err := task.createPlan(context.Background())
			if tc.wantID == 0 {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "cannot order by")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantID, task.plan.GetQuery().GetOrderByFields()[0].GetFieldId())
			require.ElementsMatch(t, []int64{100, common.TimeStampField}, task.plan.GetOutputFieldIds())
		})
	}
}

func TestNoRawDataQueryPreservesInternalDependencies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fields  []string
		ids     []int64
		requery bool
	}{
		{name: "requery with explicit locator and scalar dependency", fields: []string{common.SourceLocationFieldName, "name"}, ids: []int64{100, 102, 103, common.TimeStampField}, requery: true},
		{name: "Search-by-PK vector dependency", fields: []string{common.VirtualPKFieldName, "vector"}, ids: []int64{100, 101, common.TimeStampField}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &QueryTask{
				RetrieveRequest: &internalpb.RetrieveRequest{},
				request: &milvuspb.QueryRequest{
					OutputFields: tc.fields,
				},
				schema:      noRawDataQueryTestSchema("true"),
				queryParams: &queryParams{},
				plan:        &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}},
				reQuery:     tc.requery,
			}
			task.MarkInternal()
			require.NoError(t, task.createPlan(context.Background()))
			require.ElementsMatch(t, tc.ids, task.plan.GetOutputFieldIds())
		})
	}
}

func TestNoRawDataQueryRejectsLocatorFilterAsInputError(t *testing.T) {
	task := &QueryTask{
		RetrieveRequest: &internalpb.RetrieveRequest{},
		request:         &milvuspb.QueryRequest{Expr: common.SourceLocationFieldName + ` == "file"`},
		schema:          noRawDataQueryTestSchema("true"),
		queryParams:     &queryParams{},
	}
	err := task.createPlan(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
	require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
	require.ErrorContains(t, err, "output-only")
}

func TestNoRawDataQueryRESTDefaultProjection(t *testing.T) {
	for _, tc := range []struct {
		name, mode, field string
		restDefault       bool
		reject            bool
		wantIDs           []int64
	}{
		{name: "REST default", mode: "true", field: "*", restDefault: true, wantIDs: []int64{100}},
		{name: "explicit wildcard", mode: "true", field: "*", reject: true},
		{name: "explicit locator", mode: "true", field: common.SourceLocationFieldName, restDefault: true, wantIDs: []int64{100, 103}},
		{name: "REST default when disabled", mode: "false", field: "*", restDefault: true, wantIDs: []int64{100, 101, 102, 103, 104}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.restDefault {
				ctx = requestutil.WithRESTDefaultOutputFields(ctx)
			}
			task := &QueryTask{
				RetrieveRequest: &internalpb.RetrieveRequest{},
				request:         &milvuspb.QueryRequest{OutputFields: []string{tc.field}},
				schema:          noRawDataQueryTestSchema(tc.mode),
				queryParams:     &queryParams{},
			}
			err := task.createPlan(ctx)
			if tc.reject {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "no-raw-data mode")
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, append(tc.wantIDs, common.TimeStampField), task.plan.GetOutputFieldIds())
		})
	}
}
