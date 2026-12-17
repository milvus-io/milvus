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
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Exercise real preprocessing: Strong and ordinary queries honor schema fences,
// while iterator continuations and Search requery retain their own snapshots.
func TestQueryTaskPreExecuteSnapshotFences(t *testing.T) {
	for _, scenario := range []struct {
		name                               string
		guarantee, wantMvcc, wantGuarantee uint64
		iterator                           bool
	}{
		{name: "strong_first_read", wantGuarantee: 300},
		{name: "ordinary_customized", guarantee: 400, wantGuarantee: 400},
		{name: "iterator_continuation", guarantee: 150, iterator: true, wantMvcc: 150, wantGuarantee: 150},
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
			}
			if scenario.guarantee > 0 {
				task.request.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
			}
			if scenario.iterator {
				task.request.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			}
			require.NoError(t, compileQuery(ctx, t, task))
			require.Equal(t, scenario.wantMvcc, task.GetMvccTimestamp())
			require.Equal(t, scenario.wantGuarantee, task.GetGuaranteeTimestamp())
		})
	}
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
		Name:       "test_collection",
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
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
			require.True(t, task.CanSkipAllocTimestamp())
			task.SetTs(schedulerTS)

			require.NoError(t, compileQuery(ctx, t, task))
			require.Equal(t, commonpb.ConsistencyLevel_Strong, task.GetConsistencyLevel())
			require.Equal(t, tsoutil.ComposeTSByTime(tc.guaranteeTime), task.GetGuaranteeTimestamp())
			// StreamingNode selects Strong MVCC. TTL uses the cluster clock
			// and the schema fence during preprocessing.
			require.Zero(t, task.GetMvccTimestamp())
			require.Equal(t, uint64(tc.guaranteeTime.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
			require.Equal(t, tsoutil.ComposeTSByTime(schedulerTime.Add(-collectionTTL)), task.GetCollectionTtlTimestamps())
		})
	}
}

// The level forwarded to QueryView decides how the read is planned (Strong
// and Session wait for pending WAL writes; Bounded and Eventually do not), so
// it must be the level the guarantee timestamp was computed from, not the raw
// request field. SDKs that defer to the collection default send a placeholder
// level with use_default_consistency=true: pymilvus sends 0 (Strong), the Go
// SDK sends Bounded.
func TestQueryTaskPreExecuteForwardsResolvedConsistencyLevel(t *testing.T) {
	const collectionID = int64(100)
	schedulerTime := time.Unix(1_700_000_000, 0)
	schedulerTS := tsoutil.ComposeTSByTime(schedulerTime)
	graceful := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	boundedTS := tsoutil.ComposeTSByTime(schedulerTime.Add(-graceful))

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	})
	info := &collectionInfo{CollID: collectionID, Schema: schema}
	for _, m := range []*mockey.Mocker{
		mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil),
		mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil),
		mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil),
		mockey.Mock((*metacache.MetaCache).GetPartitions).Return(map[string]UniqueID{
			paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): 200,
		}, nil).Build(),
	} {
		defer m.UnPatch()
	}

	for _, tc := range []struct {
		name             string
		collectionLevel  commonpb.ConsistencyLevel
		requestLevel     commonpb.ConsistencyLevel
		useDefault       bool
		requestGuarantee uint64
		wantLevel        commonpb.ConsistencyLevel
		wantGuarantee    uint64
	}{
		{
			name:            "pymilvus default on bounded collection",
			collectionLevel: commonpb.ConsistencyLevel_Bounded,
			requestLevel:    commonpb.ConsistencyLevel_Strong,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Bounded,
			wantGuarantee:   boundedTS,
		},
		{
			name:            "pymilvus default on eventually collection",
			collectionLevel: commonpb.ConsistencyLevel_Eventually,
			requestLevel:    commonpb.ConsistencyLevel_Strong,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Eventually,
			wantGuarantee:   1,
		},
		{
			name:            "go sdk default on strong collection",
			collectionLevel: commonpb.ConsistencyLevel_Strong,
			requestLevel:    commonpb.ConsistencyLevel_Bounded,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Strong,
			wantGuarantee:   schedulerTS,
		},
		{
			// No session timestamp is sent, so the guarantee is 0; QueryView
			// must still plan it as Session (Strong) to keep read-your-writes.
			name:            "go sdk default on session collection",
			collectionLevel: commonpb.ConsistencyLevel_Session,
			requestLevel:    commonpb.ConsistencyLevel_Bounded,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Session,
			wantGuarantee:   0,
		},
		{
			name:            "explicit level overrides collection",
			collectionLevel: commonpb.ConsistencyLevel_Bounded,
			requestLevel:    commonpb.ConsistencyLevel_Eventually,
			wantLevel:       commonpb.ConsistencyLevel_Eventually,
			wantGuarantee:   1,
		},
		{
			// Compatibility: the legacy marker (level 0 with a placeholder
			// guarantee timestamp) only selects the guarantee; the level
			// stays 0, so QueryView keeps planning it as Strong.
			name:             "legacy bounded marker stays strong",
			collectionLevel:  commonpb.ConsistencyLevel_Bounded,
			requestLevel:     commonpb.ConsistencyLevel_Strong,
			requestGuarantee: 2,
			wantLevel:        commonpb.ConsistencyLevel_Strong,
			wantGuarantee:    boundedTS,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info.ConsistencyLevel = tc.collectionLevel
			ctx := context.Background()
			task := &QueryTask{
				baseTask:        baseTask{MetaCache: newTestCache()},
				Condition:       NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
				ctx:             ctx,
				request: &milvuspb.QueryRequest{
					Base:                  &commonpb.MsgBase{},
					DbName:                "default",
					CollectionName:        "test_collection",
					Expr:                  "id in [1]",
					OutputFields:          []string{"id"},
					ConsistencyLevel:      tc.requestLevel,
					UseDefaultConsistency: tc.useDefault,
					GuaranteeTimestamp:    tc.requestGuarantee,
				},
			}
			require.NoError(t, task.OnEnqueue())
			task.SetTs(schedulerTS)

			require.NoError(t, compileQuery(ctx, t, task))
			require.Equal(t, tc.wantGuarantee, task.GetGuaranteeTimestamp())
			require.Equal(t, tc.wantLevel, task.GetConsistencyLevel())
		})
	}
}

func TestQueryTask_all(t *testing.T) {
	var (
		ctx = context.TODO()

		collectionName = t.Name() + funcutil.GenRandomStr()

		expr = fmt.Sprintf("%s > 0", testInt64Field)
	)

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
		}

		assert.NoError(t, task.OnEnqueue())

		// test query task with timeout
		ctx1, cancel1 := context.WithTimeout(ctx, 10*time.Second)
		defer cancel1()
		// before preExecute
		assert.Equal(t, typeutil.ZeroTimestamp, task.TimeoutTimestamp)
		task.ctx = ctx1
		assert.NoError(t, compileQuery(ctx1, t, task))

		{
			setReadOption(t, &paramtable.Get().ProxyCfg.MustUsePartitionKey, true)
			err := compileQuery(ctx, t, task)
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			setReadOption(t, &paramtable.Get().ProxyCfg.MustUsePartitionKey, false)
		}

		// after preExecute
		assert.Greater(t, task.TimeoutTimestamp, typeutil.ZeroTimestamp)

		// check reduce_stop_for_best
		assert.Equal(t, false, task.GetReduceStopForBest())
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   ReduceStopForBestKey,
			Value: "trxxxx",
		})
		assert.Error(t, compileQuery(ctx, t, task))
		task.request.QueryParams = task.request.QueryParams[0 : len(task.request.QueryParams)-1]

		// check parse collection id
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "trxxxx",
		})
		err := compileQuery(ctx, t, task)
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
		err = compileQuery(ctx, t, task)
		assert.Error(t, err)
		task.request.QueryParams = make([]*commonpb.KeyValuePair, 0)

		require.NoError(t, task.PreExecute(ctx))
		var scanErr error
		scan := mockey.Mock(mockey.GetMethod(task.viewQueryClient.Legacy(), "Query")).To(func(_ context.Context, r *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			if scanErr != nil {
				return nil, scanErr
			}
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{}}}, nil
		}).Build()
		defer scan.UnPatch()
		scanErr = context.Canceled
		cancelErr := task.Execute(ctx)
		require.True(t, errors.Is(cancelErr, context.Canceled))
		require.Equal(t, merr.CanceledCode, merr.Code(cancelErr))

		for _, cause := range []error{merr.ErrChannelNotAvailable, merr.ErrServiceInternal} {
			scanErr = cause
			require.ErrorIs(t, task.Execute(ctx), cause)
		}
		require.False(t, task.executeStart.IsZero())
		scanErr = nil
		executed := executeLatencyCount(t, task.getQueryLabel(), "query")
		assert.NoError(t, task.Execute(ctx))
		// Observed after the reduce, in PostExecute.
		assert.Equal(t, executed, executeLatencyCount(t, task.getQueryLabel(), "query"))

		assert.NoError(t, task.PostExecute(ctx))
		assert.Equal(t, executed+1, executeLatencyCount(t, task.getQueryLabel(), "query"))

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
		}
		// simulate scheduler enqueue task
		enqueTs := uint64(10000)
		qt.SetTs(enqueTs)
		qtErr := compileQuery(context.TODO(), t, qt)
		assert.Nil(t, qtErr)
		assert.True(t, qt.queryParams.isIterator)
		scan := mockey.Mock(mockey.GetMethod(qt.viewQueryClient.Legacy(), "Query")).Return(&queryclient.LegacyQueryResult{}, nil).Build()
		qtErr = qt.Execute(ctx)
		scan.UnPatch()
		assert.Nil(t, qtErr)
		// The next page must reuse the original scalar barrier.
		assert.Equal(t, enqueTs, qt.result.GetSessionTs())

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
		}
		qtErr = compileQuery(context.TODO(), t, qt)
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
			err := compileQuery(ctx, t, task)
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
			err := compileQuery(ctx, t, task)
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
			err := compileQuery(ctx, t, task)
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
			err := compileQuery(ctx, t, task)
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
			err := compileQuery(ctx, t, task)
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
		}
		assert.NoError(t, task.OnEnqueue())
		err := compileQuery(ctx, t, task)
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
		}
		assert.NoError(t, task.OnEnqueue())
		err := compileQuery(ctx, t, task)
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
}

func Test_filterSystemFields(t *testing.T) {
	outputFieldIDs := []UniqueID{common.RowIDField, common.TimeStampField, common.StartOfUserFieldID}
	filtered := filterSystemFields(outputFieldIDs)
	assert.ElementsMatch(t, []UniqueID{common.StartOfUserFieldID}, filtered)
}

func executeLatencyCount(t *testing.T, label, path string) uint64 {
	m := &dto.Metric{}
	require.NoError(t, metrics.ProxyQueryExecuteLatency.WithLabelValues(paramtable.GetStringNodeID(), label, path).(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

func TestQueryTaskPartitionKeyRead(t *testing.T) {
	ctx := context.Background()
	schema := createTestSchema().CollectionSchema
	schema.Fields[2].IsPartitionKey = true
	info := &collectionInfo{Schema: mustNewSchemaInfo(schema)}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(100), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"p0": 17}, nil)
	task := &QueryTask{
		ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		request:         &milvuspb.QueryRequest{CollectionName: schema.Name, OutputFields: []string{"id"}, Expr: "name == 'alice'"},
	}
	t.Run("explicit partition", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetPartitionsIndex, []string{"p0"}, nil)
		task.request.PartitionNames = []string{"p0"}
		require.ErrorIs(t, compileQuery(ctx, t, task), merr.ErrParameterInvalid)
		task.request.PartitionNames = nil
	})
	t.Run("partition index unavailable", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetPartitionsIndex, nil, merr.ErrServiceUnavailable)
		require.ErrorIs(t, compileQuery(ctx, t, task), merr.ErrServiceUnavailable)
	})
	t.Run("resolve partition", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetPartitionsIndex, []string{"p0"}, nil)
		require.NoError(t, compileQuery(ctx, t, task))
		require.Equal(t, []int64{17}, task.GetPartitionIDs())
	})
}

func TestReadTasksRejectInvalidScope(t *testing.T) {
	namespace := "ns"
	for _, tc := range []struct {
		name                          string
		idErr, infoErr, partitionsErr error
		params                        []*commonpb.KeyValuePair
		namespace                     *string
		partitions                    []string
		want                          error
	}{
		{name: "collection resolution failed", idErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "collection metadata unavailable", infoErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "partition metadata unavailable", partitions: []string{"p0"}, partitionsErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "invalid partition", partitions: []string{""}, want: merr.ErrParameterInvalid},
		{name: "unexpected namespace", namespace: &namespace, want: merr.ErrParameterInvalid},
		{name: "invalid timezone", params: []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: "Invalid/Timezone"}}, want: merr.ErrParameterInvalid},
		{name: "invalid ignore growing", params: []*commonpb.KeyValuePair{{Key: IgnoreGrowingKey, Value: "maybe"}}, want: merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			schema := createTestSchema()
			mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(100), tc.idErr)
			mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, tc.infoErr)
			mockTest(t, (*metacache.MetaCache).GetPartitions, nil, tc.partitionsErr)
			query := &QueryTask{
				ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
				request:         &milvuspb.QueryRequest{CollectionName: schema.Name, Expr: "id > 0", QueryParams: tc.params, PartitionNames: tc.partitions, Namespace: tc.namespace},
			}
			search := &SearchTask{
				ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
				SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}},
				request:       &milvuspb.SearchRequest{CollectionName: schema.Name, Nq: 1, SearchParams: append(getValidSearchParams(), tc.params...), PartitionNames: tc.partitions, Namespace: tc.namespace},
			}
			require.ErrorIs(t, compileQuery(ctx, t, query), tc.want)
			require.ErrorIs(t, compileSearch(ctx, t, search), tc.want)
		})
	}
}

func TestQueryTaskIteratorByPrimaryKey(t *testing.T) {
	ctx := context.Background()
	schema := createTestSchema()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(42), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"p0": 17}, nil)
	snapshot := time.Unix(1700000000, 0)
	task := &QueryTask{
		ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		request: &milvuspb.QueryRequest{
			CollectionName: schema.Name, OutputFields: []string{"id"}, Expr: "id in [ 7 ]",
			GuaranteeTimestamp: tsoutil.ComposeTSByTime(snapshot),
			QueryParams:        []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}, {Key: ReduceStopForBestKey, Value: "true"}},
		},
	}
	task.SetTs(tsoutil.ComposeTSByTime(snapshot.Add(time.Hour)))
	require.NoError(t, compileQuery(ctx, t, task))
	require.Equal(t, task.request.GuaranteeTimestamp, task.GetMvccTimestamp())
	require.Equal(t, tsoutil.ComposeTSByTime(snapshot.Add(-time.Minute)), task.GetCollectionTtlTimestamps())
	require.True(t, task.GetReduceStopForBest())
}

var (
	translateToOutputFieldIDs = queryclient.TranslateToOutputFieldIDs
	filterSystemFields        = queryclient.FilterSystemFields
)

func translateOrderByFields(fields []string, groups []int64, schema *schemapb.CollectionSchema) ([]*planpb.OrderByField, error) {
	specs, err := orderby.ParseFieldSpecs(fields)
	if err != nil {
		return nil, err
	}
	return queryclient.TranslateOrderByFields(specs, groups, schema)
}
