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

package rootcoord

import (
	"context"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	rlinternal "github.com/milvus-io/milvus/internal/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQuotaCenter(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	core, err := NewCore(ctx)
	assert.NoError(t, err)
	core.tsoAllocator = newMockTsoAllocator()

	pcm := proxyutil.NewMockProxyClientManager(t)

	dc := mocks.NewMixCoord(t)
	dc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.DataCoordTopology{}, nil).Maybe()

	collectionIDToPartitionIDs := map[int64][]int64{
		1: {},
		2: {},
		3: {},
	}

	collectionIDToDBID := typeutil.NewConcurrentMap[int64, int64]()
	collectionIDToDBID.Insert(1, 0)
	collectionIDToDBID.Insert(2, 0)
	collectionIDToDBID.Insert(3, 0)
	collectionIDToDBID.Insert(4, 1)

	t.Run("test QuotaCenter", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)

		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.Start()
		time.Sleep(10 * time.Millisecond)
		quotaCenter.stop()
	})

	t.Run("test QuotaCenter stop", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)

		paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaCenterCollectInterval.Key, "1")
		defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaCenterCollectInterval.Key)
		// mock query coord stuck for  at most 10s
		dc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, gmr *milvuspb.GetMetricsRequest) (*metricsinfo.QueryCoordTopology, error) {
			counter := 0
			for {
				select {
				case <-ctx.Done():
					return nil, merr.ErrCollectionNotFound
				default:
					if counter < 10 {
						time.Sleep(1 * time.Second)
						counter++
					}
				}
			}
		})

		meta.EXPECT().GetCollectionByID(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				Name: "default",
				ID:   1,
			},
		}, nil).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.Start()
		time.Sleep(3 * time.Second)

		// assert stop won't stuck more than 5s
		start := time.Now()
		quotaCenter.stop()
		assert.True(t, time.Since(start).Seconds() <= 5)
	})

	t.Run("test collectMetrics", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				Name: "default",
				ID:   1,
			},
		}, nil).Maybe()

		dc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.QueryCoordTopology{}, nil)
		dc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		err = quotaCenter.collectMetrics()
		assert.Error(t, err)

		dc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		dc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		quotaCenter = NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		err = quotaCenter.collectMetrics()
		assert.Error(t, err)
	})

	t.Run("list database fail", func(t *testing.T) {
		dc2 := mocks.NewMixCoord(t)
		pcm2 := proxyutil.NewMockProxyClientManager(t)
		meta := mockrootcoord.NewIMetaTable(t)

		dc2.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.QueryCoordTopology{}, nil).Once()
		dc2.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.DataCoordTopology{}, nil).Once()

		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, errors.New("mock error")).Once()
		quotaCenter := NewQuotaCenter(pcm2, dc2, core.tsoAllocator, meta)
		err = quotaCenter.collectMetrics()
		assert.Error(t, err)
	})

	t.Run("get collection by id fail, querynode", func(t *testing.T) {
		dc2 := mocks.NewMixCoord(t)
		pcm2 := proxyutil.NewMockProxyClientManager(t)
		meta := mockrootcoord.NewIMetaTable(t)

		queryCoordTopology := &metricsinfo.QueryCoordTopology{
			Cluster: metricsinfo.QueryClusterTopology{
				ConnectedNodes: []metricsinfo.QueryNodeInfos{
					{
						QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
							Effect: metricsinfo.NodeEffect{
								CollectionIDs: []int64{1000},
							},
						},
						CollectionMetrics: &metricsinfo.QueryNodeCollectionMetrics{
							CollectionRows: map[int64]int64{
								1000: 100,
							},
						},
					},
				},
			},
		}
		dc2.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(queryCoordTopology, nil).Once()
		dc2.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.DataCoordTopology{}, nil).Once()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				ID:   1,
				Name: "default",
			},
		}, nil).Once()
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, errors.New("mock err: get collection by id")).Once()

		quotaCenter := NewQuotaCenter(pcm2, dc2, core.tsoAllocator, meta)
		err = quotaCenter.collectMetrics()
		assert.NoError(t, err)
	})

	t.Run("get collection by id fail, datanode", func(t *testing.T) {
		dc2 := mocks.NewMixCoord(t)
		pcm2 := proxyutil.NewMockProxyClientManager(t)
		meta := mockrootcoord.NewIMetaTable(t)

		dc2.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(&metricsinfo.QueryCoordTopology{}, nil).Once()
		dataCoordTopology := &metricsinfo.DataCoordTopology{
			Cluster: metricsinfo.DataClusterTopology{
				ConnectedDataNodes: []metricsinfo.DataNodeInfos{
					{
						QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
							Effect: metricsinfo.NodeEffect{
								CollectionIDs: []int64{1000},
							},
						},
					},
				},
			},
		}
		dc2.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(dataCoordTopology, nil).Once()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				ID:   1,
				Name: "default",
			},
		}, nil).Once()
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, errors.New("mock err: get collection by id")).Once()

		quotaCenter := NewQuotaCenter(pcm2, dc2, core.tsoAllocator, meta)
		err = quotaCenter.collectMetrics()
		assert.NoError(t, err)
	})

	t.Run("test force deny reading collection", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)

		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.readableCollections).Maybe()
		err := quotaCenter.resetAllCurrentRates()
		assert.NoError(t, err)

		Params.Save(Params.QuotaConfig.ForceDenyReading.Key, "true")
		defer Params.Reset(Params.QuotaConfig.ForceDenyReading.Key)
		quotaCenter.calculateReadRates()

		for collectionID := range collectionIDToPartitionIDs {
			collectionLimiters := quotaCenter.rateLimiter.GetCollectionLimiters(0, collectionID)
			assert.NotNil(t, collectionLimiters)

			limiters := collectionLimiters.GetLimiters()
			assert.NotNil(t, limiters)

			for _, rt := range []internalpb.RateType{
				internalpb.RateType_DQLSearch,
				internalpb.RateType_DQLQuery,
			} {
				ret, ok := limiters.Get(rt)
				assert.True(t, ok)
				assert.Equal(t, ret.Limit(), Limit(0))
			}
		}
	})

	t.Run("test force deny writing", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().
			GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).
			Return(nil, merr.ErrCollectionNotFound).
			Maybe()

		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.collectionIDToDBID = typeutil.NewConcurrentMap[int64, int64]()
		quotaCenter.collectionIDToDBID.Insert(1, 0)
		quotaCenter.collectionIDToDBID.Insert(2, 0)
		quotaCenter.collectionIDToDBID.Insert(3, 0)

		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.writableCollections[0][1] = append(quotaCenter.writableCollections[0][1], 1000)
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()

		err := quotaCenter.resetAllCurrentRates()
		assert.NoError(t, err)

		err = quotaCenter.forceDenyWriting(commonpb.ErrorCode_ForceDeny, false, nil, []int64{4}, nil, "test")
		assert.NoError(t, err)

		err = quotaCenter.forceDenyWriting(commonpb.ErrorCode_ForceDeny, false, nil, []int64{1, 2, 3}, map[int64][]int64{
			1: {1000},
		}, "test")
		assert.NoError(t, err)

		for collectionID := range collectionIDToPartitionIDs {
			collectionLimiters := quotaCenter.rateLimiter.GetCollectionLimiters(0, collectionID)
			assert.NotNil(t, collectionLimiters)

			limiters := collectionLimiters.GetLimiters()
			assert.NotNil(t, limiters)

			for _, rt := range []internalpb.RateType{
				internalpb.RateType_DMLInsert,
				internalpb.RateType_DMLDelete,
				internalpb.RateType_DMLBulkLoad,
			} {
				ret, ok := limiters.Get(rt)
				assert.True(t, ok)
				assert.Equal(t, ret.Limit(), Limit(0))
			}
		}

		err = quotaCenter.forceDenyWriting(commonpb.ErrorCode_ForceDeny, false, []int64{0}, nil, nil, "test")
		assert.NoError(t, err)
		dbLimiters := quotaCenter.rateLimiter.GetDatabaseLimiters(0)
		assert.NotNil(t, dbLimiters)
		limiters := dbLimiters.GetLimiters()
		assert.NotNil(t, limiters)
		for _, rt := range []internalpb.RateType{
			internalpb.RateType_DMLInsert,
			internalpb.RateType_DMLDelete,
			internalpb.RateType_DMLBulkLoad,
		} {
			ret, ok := limiters.Get(rt)
			assert.True(t, ok)
			assert.Equal(t, ret.Limit(), Limit(0))
		}
	})

	t.Run("disk quota exhausted", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().
			GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).
			Return(nil, merr.ErrCollectionNotFound).
			Maybe()

		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.collectionIDToDBID = typeutil.NewConcurrentMap[int64, int64]()
		quotaCenter.collectionIDToDBID.Insert(1, 0)
		quotaCenter.collectionIDToDBID.Insert(2, 0)

		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.writableCollections[0][1] = append(quotaCenter.writableCollections[0][1], 1000)
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()

		err := quotaCenter.resetAllCurrentRates()
		assert.NoError(t, err)

		updateLimit := func(node *rlinternal.RateLimiterNode, rateType internalpb.RateType, limit int64) {
			limiter, ok := node.GetLimiters().Get(rateType)
			if !ok {
				return
			}
			limiter.SetLimit(Limit(limit))
		}
		assertLimit := func(node *rlinternal.RateLimiterNode, rateType internalpb.RateType, expectValue int64) {
			limiter, ok := node.GetLimiters().Get(rateType)
			if !ok {
				assert.FailNow(t, "limiter not found")
				return
			}
			assert.EqualValues(t, expectValue, limiter.Limit())
		}

		updateLimit(quotaCenter.rateLimiter.GetRootLimiters(), internalpb.RateType_DMLInsert, 10)
		updateLimit(quotaCenter.rateLimiter.GetRootLimiters(), internalpb.RateType_DMLDelete, 9)
		updateLimit(quotaCenter.rateLimiter.GetDatabaseLimiters(0), internalpb.RateType_DMLInsert, 10)
		updateLimit(quotaCenter.rateLimiter.GetDatabaseLimiters(0), internalpb.RateType_DMLDelete, 9)
		updateLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 1), internalpb.RateType_DMLInsert, 10)
		updateLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 1), internalpb.RateType_DMLDelete, 9)
		updateLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 2), internalpb.RateType_DMLInsert, 10)
		updateLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 2), internalpb.RateType_DMLDelete, 9)

		err = quotaCenter.forceDenyWriting(commonpb.ErrorCode_DiskQuotaExhausted, true, []int64{0}, []int64{1}, nil, "test")
		assert.NoError(t, err)

		assertLimit(quotaCenter.rateLimiter.GetRootLimiters(), internalpb.RateType_DMLInsert, 0)
		assertLimit(quotaCenter.rateLimiter.GetRootLimiters(), internalpb.RateType_DMLDelete, 9)
		assertLimit(quotaCenter.rateLimiter.GetDatabaseLimiters(0), internalpb.RateType_DMLInsert, 0)
		assertLimit(quotaCenter.rateLimiter.GetDatabaseLimiters(0), internalpb.RateType_DMLDelete, 9)
		assertLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 1), internalpb.RateType_DMLInsert, 0)
		assertLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 1), internalpb.RateType_DMLDelete, 9)
		assertLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 2), internalpb.RateType_DMLInsert, 10)
		assertLimit(quotaCenter.rateLimiter.GetCollectionLimiters(0, 2), internalpb.RateType_DMLDelete, 9)
	})

	t.Run("test calculateRates", func(t *testing.T) {
		forceBak := Params.QuotaConfig.ForceDenyWriting.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.ForceDenyWriting.Key, "false")
		defer func() {
			paramtable.Get().Save(Params.QuotaConfig.ForceDenyWriting.Key, forceBak)
		}()

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{}, nil).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.clearMetrics()
		err = quotaCenter.calculateRates()
		assert.NoError(t, err)
		alloc := newMockTsoAllocator()
		alloc.GenerateTSOF = func(count uint32) (typeutil.Timestamp, error) {
			return 0, errors.New("mock tso err")
		}
		quotaCenter.tsoAllocator = alloc
		quotaCenter.clearMetrics()
		err = quotaCenter.calculateRates()
		assert.Error(t, err)
	})

	t.Run("test getTimeTickDelayFactor factors", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		type ttCase struct {
			maxTtDelay     time.Duration
			curTt          time.Time
			fgTt           time.Time
			expectedFactor float64
		}
		t0 := time.Now()
		ttCases := []ttCase{
			{10 * time.Second, t0, t0.Add(1 * time.Second), 1},
			{10 * time.Second, t0, t0, 1},
			{10 * time.Second, t0.Add(1 * time.Second), t0, 0.9},
			{10 * time.Second, t0.Add(2 * time.Second), t0, 0.8},
			{10 * time.Second, t0.Add(5 * time.Second), t0, 0.5},
			{10 * time.Second, t0.Add(7 * time.Second), t0, 0.3},
			{10 * time.Second, t0.Add(9 * time.Second), t0, 0.1},
			{10 * time.Second, t0.Add(10 * time.Second), t0, 0},
			{10 * time.Second, t0.Add(100 * time.Second), t0, 0},
		}

		backup := Params.QuotaConfig.MaxTimeTickDelay.GetValue()

		for _, c := range ttCases {
			paramtable.Get().Save(Params.QuotaConfig.MaxTimeTickDelay.Key, fmt.Sprintf("%f", c.maxTtDelay.Seconds()))
			fgTs := tsoutil.ComposeTSByTime(c.fgTt)
			quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Fgm: metricsinfo.FlowGraphMetric{
						NumFlowGraph:        1,
						MinFlowGraphTt:      fgTs,
						MinFlowGraphChannel: "dml",
					},
				},
			}
			curTs := tsoutil.ComposeTSByTime(c.curTt)
			factors := quotaCenter.getTimeTickDelayFactor(curTs)
			for _, factor := range factors {
				assert.True(t, math.Abs(factor-c.expectedFactor) < 0.01)
			}
		}

		Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, backup)
	})

	t.Run("test TimeTickDelayFactor factors", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		type ttCase struct {
			delay          time.Duration
			expectedFactor float64
		}
		ttCases := []ttCase{
			{0 * time.Second, 1},
			{1 * time.Second, 0.9},
			{2 * time.Second, 0.8},
			{5 * time.Second, 0.5},
			{7 * time.Second, 0.3},
			{9 * time.Second, 0.1},
			{10 * time.Second, 0},
			{100 * time.Second, 0},
		}

		backup := Params.QuotaConfig.MaxTimeTickDelay.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.DMLLimitEnabled.Key, "true")
		paramtable.Get().Save(Params.QuotaConfig.TtProtectionEnabled.Key, "true")
		paramtable.Get().Save(Params.QuotaConfig.MaxTimeTickDelay.Key, "10.0")
		paramtable.Get().Save(Params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "100.0")
		paramtable.Get().Save(Params.QuotaConfig.DMLMinInsertRatePerCollection.Key, "0.0")
		paramtable.Get().Save(Params.QuotaConfig.DMLMaxDeleteRatePerCollection.Key, "100.0")
		paramtable.Get().Save(Params.QuotaConfig.DMLMinDeleteRatePerCollection.Key, "0.0")
		forceBak := Params.QuotaConfig.ForceDenyWriting.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.ForceDenyWriting.Key, "false")
		defer func() {
			paramtable.Get().Save(Params.QuotaConfig.ForceDenyWriting.Key, forceBak)
		}()

		alloc := newMockTsoAllocator()
		quotaCenter.tsoAllocator = alloc
		for _, c := range ttCases {
			minTS := tsoutil.ComposeTSByTime(time.Now())
			hackCurTs := tsoutil.ComposeTSByTime(time.Now().Add(c.delay))
			alloc.GenerateTSOF = func(count uint32) (typeutil.Timestamp, error) {
				return hackCurTs, nil
			}
			quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Fgm: metricsinfo.FlowGraphMetric{
						NumFlowGraph:        1,
						MinFlowGraphTt:      minTS,
						MinFlowGraphChannel: "dml",
					},
					Effect: metricsinfo.NodeEffect{
						CollectionIDs: []int64{1, 2, 3},
					},
				},
			}
			quotaCenter.dataNodeMetrics = map[UniqueID]*metricsinfo.DataNodeQuotaMetrics{
				11: {
					Fgm: metricsinfo.FlowGraphMetric{
						NumFlowGraph:        1,
						MinFlowGraphTt:      minTS,
						MinFlowGraphChannel: "dml",
					},
					Effect: metricsinfo.NodeEffect{
						CollectionIDs: []int64{1, 2, 3},
					},
				},
			}
			quotaCenter.writableCollections = map[int64]map[int64][]int64{
				0: collectionIDToPartitionIDs,
			}
			meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
			quotaCenter.collectionIDToDBID = collectionIDToDBID
			err = quotaCenter.resetAllCurrentRates()
			assert.NoError(t, err)

			err = quotaCenter.calculateWriteRates()
			assert.NoError(t, err)

			limit, ok := quotaCenter.rateLimiter.GetCollectionLimiters(0, 1).GetLimiters().Get(internalpb.RateType_DMLDelete)
			assert.True(t, ok)
			assert.NotNil(t, limit)

			deleteFactor := float64(limit.Limit()) / Params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat()
			assert.True(t, math.Abs(deleteFactor-c.expectedFactor) < 0.01)
		}
		Params.Save(Params.QuotaConfig.MaxTimeTickDelay.Key, backup)
	})

	t.Run("test calculateReadRates", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				ID:   0,
				Name: "default",
			},
			{
				ID:   1,
				Name: "db1",
			},
		}, nil).Maybe()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()

		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.clearMetrics()
		quotaCenter.collectionIDToDBID = collectionIDToDBID
		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: {1: {}},
			1: {2: {}},
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.readableCollections).Maybe()
		quotaCenter.dbs.Insert("default", 0)
		quotaCenter.dbs.Insert("db1", 1)

		paramtable.Get().Save(Params.QuotaConfig.ForceDenyReading.Key, "false")
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Unset()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, i int64, u uint64) (*model.Database, error) {
				if i == 1 {
					return &model.Database{
						ID:   1,
						Name: "db1",
						Properties: []*commonpb.KeyValuePair{
							{
								Key:   common.DatabaseForceDenyReadingKey,
								Value: "true",
							},
						},
					}, nil
				}
				return nil, errors.New("mock error")
			}).Maybe()
		quotaCenter.resetAllCurrentRates()
		err = quotaCenter.calculateReadRates()
		assert.NoError(t, err)
		assert.NoError(t, err)
		rln := quotaCenter.rateLimiter.GetDatabaseLimiters(0)
		limiters := rln.GetLimiters()
		a, _ := limiters.Get(internalpb.RateType_DQLSearch)
		assert.NotEqual(t, Limit(0), a.Limit())
		b, _ := limiters.Get(internalpb.RateType_DQLQuery)
		assert.NotEqual(t, Limit(0), b.Limit())

		rln = quotaCenter.rateLimiter.GetDatabaseLimiters(1)
		limiters = rln.GetLimiters()
		a, _ = limiters.Get(internalpb.RateType_DQLSearch)
		assert.Equal(t, Limit(0), a.Limit())
		b, _ = limiters.Get(internalpb.RateType_DQLQuery)
		assert.Equal(t, Limit(0), b.Limit())
	})

	t.Run("test calculateWriteRates", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		err = quotaCenter.calculateWriteRates()
		assert.NoError(t, err)

		// force deny
		paramtable.Get().Save(Params.QuotaConfig.ForceDenyWriting.Key, "true")
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
			1: {4: {}},
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.collectionIDToDBID = collectionIDToDBID
		quotaCenter.collectionIDToDBID = collectionIDToDBID
		quotaCenter.resetAllCurrentRates()
		err = quotaCenter.calculateWriteRates()
		assert.NoError(t, err)
		limiters := quotaCenter.rateLimiter.GetRootLimiters().GetLimiters()
		a, _ := limiters.Get(internalpb.RateType_DMLInsert)
		assert.Equal(t, Limit(0), a.Limit())
		c, _ := limiters.Get(internalpb.RateType_DMLDelete)
		assert.Equal(t, Limit(0), c.Limit())

		paramtable.Get().Reset(Params.QuotaConfig.ForceDenyWriting.Key)

		// force deny writing for databases
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, i int64, u uint64) (*model.Database, error) {
				if i == 1 {
					return &model.Database{
						ID:   1,
						Name: "db4",
						Properties: []*commonpb.KeyValuePair{
							{
								Key:   common.DatabaseForceDenyWritingKey,
								Value: "true",
							},
						},
					}, nil
				}
				return nil, errors.New("mock error")
			}).Maybe()
		quotaCenter.resetAllCurrentRates()
		err = quotaCenter.calculateWriteRates()
		assert.NoError(t, err)
		rln := quotaCenter.rateLimiter.GetDatabaseLimiters(0)
		limiters = rln.GetLimiters()
		a, _ = limiters.Get(internalpb.RateType_DMLInsert)
		assert.NotEqual(t, Limit(0), a.Limit())
		c, _ = limiters.Get(internalpb.RateType_DMLDelete)
		assert.NotEqual(t, Limit(0), c.Limit())

		rln = quotaCenter.rateLimiter.GetDatabaseLimiters(1)
		limiters = rln.GetLimiters()
		a, _ = limiters.Get(internalpb.RateType_DMLInsert)
		assert.Equal(t, Limit(0), a.Limit())
		c, _ = limiters.Get(internalpb.RateType_DMLDelete)
		assert.Equal(t, Limit(0), c.Limit())

		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Unset()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()

		// disable tt delay protection
		disableTtBak := Params.QuotaConfig.TtProtectionEnabled.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.TtProtectionEnabled.Key, "false")
		quotaCenter.resetAllCurrentRates()
		quotaCenter.queryNodeMetrics = make(map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics)
		quotaCenter.queryNodeMetrics[0] = &metricsinfo.QueryNodeQuotaMetrics{
			Hms: metricsinfo.HardwareMetrics{
				Memory:      100,
				MemoryUsage: 100,
			},
			Effect: metricsinfo.NodeEffect{CollectionIDs: []int64{1, 2, 3}},
		}
		err = quotaCenter.calculateWriteRates()
		assert.NoError(t, err)
		for db, collections := range quotaCenter.writableCollections {
			for collection := range collections {
				states := quotaCenter.rateLimiter.GetCollectionLimiters(db, collection).GetQuotaStates()
				stateInfo, ok := states.Get(milvuspb.QuotaState_DenyToWrite)
				if db == 0 {
					assert.True(t, ok)
					assert.Equal(t, commonpb.ErrorCode_MemoryQuotaExhausted, stateInfo.ErrorCode)
				} else {
					assert.False(t, ok)
				}
			}
		}
		paramtable.Get().Save(Params.QuotaConfig.TtProtectionEnabled.Key, disableTtBak)
	})

	t.Run("test MemoryFactor factors", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		type memCase struct {
			lowWater       float64
			highWater      float64
			memUsage       uint64
			memTotal       uint64
			expectedFactor float64
		}
		memCases := []memCase{
			{0.8, 0.9, 10, 100, 1},
			{0.8, 0.9, 80, 100, 1},
			{0.8, 0.9, 82, 100, 0.8},
			{0.8, 0.9, 85, 100, 0.5},
			{0.8, 0.9, 88, 100, 0.2},
			{0.8, 0.9, 90, 100, 0},

			{0.85, 0.95, 25, 100, 1},
			{0.85, 0.95, 85, 100, 1},
			{0.85, 0.95, 87, 100, 0.8},
			{0.85, 0.95, 90, 100, 0.5},
			{0.85, 0.95, 93, 100, 0.2},
			{0.85, 0.95, 95, 100, 0},
		}

		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		for _, c := range memCases {
			paramtable.Get().Save(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key, fmt.Sprintf("%f", c.lowWater))
			paramtable.Get().Save(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, fmt.Sprintf("%f", c.highWater))
			quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Hms: metricsinfo.HardwareMetrics{
						MemoryUsage: c.memUsage,
						Memory:      c.memTotal,
					},
					Effect: metricsinfo.NodeEffect{
						NodeID:        1,
						CollectionIDs: []int64{1, 2, 3},
					},
				},
			}
			factors := quotaCenter.getMemoryFactor()

			for _, factor := range factors {
				assert.True(t, math.Abs(factor-c.expectedFactor) < 0.01)
			}
		}

		paramtable.Get().Reset(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key)
		paramtable.Get().Reset(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key)
	})

	t.Run("test QueryNode average MemoryFactor factors", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)

		params := paramtable.Get()
		params.Save(Params.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.Key, "0.7")
		params.Save(Params.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.Key, "0.8")
		params.Save(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key, "0.9")
		params.Save(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, "0.95")
		defer params.Reset(Params.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.Key)
		defer params.Reset(Params.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.Key)
		defer params.Reset(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key)
		defer params.Reset(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key)

		type node struct {
			used        uint64
			total       uint64
			collections []int64
		}
		tests := []struct {
			name     string
			nodes    []node
			expected map[int64]float64
		}{
			{
				name:     "below avg low",
				nodes:    []node{{60, 100, []int64{1}}, {70, 100, []int64{1}}},
				expected: map[int64]float64{},
			},
			{
				name:     "avg between low and high",
				nodes:    []node{{70, 100, []int64{1}}, {80, 100, []int64{1}}},
				expected: map[int64]float64{1: 0.5},
			},
			{
				name:     "avg at high denies writing",
				nodes:    []node{{75, 100, []int64{1}}, {85, 100, []int64{1}}},
				expected: map[int64]float64{1: 0},
			},
			{
				name:     "weighted by node memory",
				nodes:    []node{{50, 100, []int64{1}}, {255, 300, []int64{1}}},
				expected: map[int64]float64{1: 0.375},
			},
			{
				name:     "per collection nodes",
				nodes:    []node{{60, 100, []int64{1, 2}}, {90, 100, []int64{2}}},
				expected: map[int64]float64{2: 0.5},
			},
			{
				name:     "max check wins over avg",
				nodes:    []node{{20, 100, []int64{1}}, {94, 100, []int64{1}}},
				expected: map[int64]float64{1: 0.2},
			},
			{
				name:     "avg check wins over max",
				nodes:    []node{{65, 100, []int64{1}}, {91, 100, []int64{1}}},
				expected: map[int64]float64{1: 0.2},
			},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				quotaCenter.queryNodeMetrics = make(map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics)
				for i, n := range test.nodes {
					nodeID := UniqueID(i + 1)
					quotaCenter.queryNodeMetrics[nodeID] = &metricsinfo.QueryNodeQuotaMetrics{
						Hms: metricsinfo.HardwareMetrics{
							MemoryUsage: n.used,
							Memory:      n.total,
						},
						Effect: metricsinfo.NodeEffect{
							NodeID:        nodeID,
							CollectionIDs: n.collections,
						},
					}
				}
				quotaCenter.dataNodeMetrics = nil
				factors := quotaCenter.getMemoryFactor()
				assert.Equal(t, len(test.expected), len(lo.PickBy(factors, func(_ int64, f float64) bool { return f < 1 })))
				for collection, expected := range test.expected {
					assert.InDelta(t, expected, factors[collection], 0.001, "collection %d", collection)
				}
			})
		}
	})

	t.Run("test memory protection deny scope", func(t *testing.T) {
		paramtable.Get().Save(Params.QuotaConfig.TtProtectionEnabled.Key, "false")
		defer paramtable.Get().Reset(Params.QuotaConfig.TtProtectionEnabled.Key)
		paramtable.Get().Save(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key, "0.8")
		defer paramtable.Get().Reset(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key)
		paramtable.Get().Save(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, "0.9")
		defer paramtable.Get().Reset(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key)

		// Collections 1, 2 and 3 in db 0 are loaded, collection 4 in db 1 is not.
		newQuotaCenter := func(t *testing.T, queryNodeMetrics map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics) *QuotaCenter {
			meta := mockrootcoord.NewIMetaTable(t)
			meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
			meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()
			quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
			quotaCenter.writableCollections = map[int64]map[int64][]int64{
				0: collectionIDToPartitionIDs,
				1: {4: {}},
			}
			meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
			quotaCenter.collectionIDToDBID = collectionIDToDBID
			quotaCenter.resetAllCurrentRates()
			quotaCenter.queryNodeMetrics = queryNodeMetrics
			return quotaCenter
		}
		deniedCollections := func(quotaCenter *QuotaCenter) map[int64]commonpb.ErrorCode {
			denied := make(map[int64]commonpb.ErrorCode)
			for db, collections := range quotaCenter.writableCollections {
				for collection := range collections {
					states := quotaCenter.rateLimiter.GetCollectionLimiters(db, collection).GetQuotaStates()
					if stateInfo, ok := states.Get(milvuspb.QuotaState_DenyToWrite); ok {
						denied[collection] = stateInfo.ErrorCode
					}
				}
			}
			return denied
		}
		// Node 1 is over the high water level and loads collection 1.
		// Node 2 is under the low water level and loads collections 2 and 3.
		oneNodeOverHighWater := func() map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics {
			return map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Hms:    metricsinfo.HardwareMetrics{MemoryUsage: 95, Memory: 100},
					Effect: metricsinfo.NodeEffect{NodeID: 1, CollectionIDs: []int64{1}},
				},
				2: {
					Hms:    metricsinfo.HardwareMetrics{MemoryUsage: 10, Memory: 100},
					Effect: metricsinfo.NodeEffect{NodeID: 2, CollectionIDs: []int64{2, 3}},
				},
			}
		}

		t.Run("deny all loaded collections", func(t *testing.T) {
			quotaCenter := newQuotaCenter(t, oneNodeOverHighWater())
			assert.NoError(t, quotaCenter.calculateWriteRates())
			assert.Equal(t, map[int64]commonpb.ErrorCode{
				1: commonpb.ErrorCode_MemoryQuotaExhausted,
				2: commonpb.ErrorCode_MemoryQuotaExhausted,
				3: commonpb.ErrorCode_MemoryQuotaExhausted,
			}, deniedCollections(quotaCenter))
		})

		t.Run("deny only collections on the node when disabled", func(t *testing.T) {
			paramtable.Get().Save(Params.QuotaConfig.MemProtectionDenyAllLoaded.Key, "false")
			defer paramtable.Get().Reset(Params.QuotaConfig.MemProtectionDenyAllLoaded.Key)
			quotaCenter := newQuotaCenter(t, oneNodeOverHighWater())
			assert.NoError(t, quotaCenter.calculateWriteRates())
			assert.Equal(t, map[int64]commonpb.ErrorCode{
				1: commonpb.ErrorCode_MemoryQuotaExhausted,
			}, deniedCollections(quotaCenter))
		})

		t.Run("L0 overflow does not deny other loaded collections", func(t *testing.T) {
			paramtable.Get().Save(Params.QuotaConfig.L0SegmentRowCountProtectionEnabled.Key, "true")
			defer paramtable.Get().Reset(Params.QuotaConfig.L0SegmentRowCountProtectionEnabled.Key)
			quotaCenter := newQuotaCenter(t, map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Hms:    metricsinfo.HardwareMetrics{MemoryUsage: 10, Memory: 100},
					Effect: metricsinfo.NodeEffect{NodeID: 1, CollectionIDs: []int64{1, 2, 3}},
				},
			})
			quotaCenter.dataCoordMetrics = &metricsinfo.DataCoordQuotaMetrics{
				CollectionL0RowCount: map[int64]int64{
					2: Params.QuotaConfig.L0SegmentRowCountHighWaterLevel.GetAsInt64(),
				},
			}
			assert.NoError(t, quotaCenter.calculateWriteRates())
			assert.Equal(t, map[int64]commonpb.ErrorCode{
				2: commonpb.ErrorCode_MemoryQuotaExhausted,
			}, deniedCollections(quotaCenter))
		})
	})

	t.Run("test GrowingSegmentsSize factors", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		defaultRatio := Params.QuotaConfig.GrowingSegmentsSizeMinRateRatio.GetAsFloat()
		tests := []struct {
			low            float64
			high           float64
			growingSize    int64
			memTotal       uint64
			expectedFactor float64
		}{
			{0.8, 0.9, 10, 100, 1},
			{0.8, 0.9, 80, 100, 1},
			{0.8, 0.9, 82, 100, 0.8},
			{0.8, 0.9, 85, 100, 0.5},
			{0.8, 0.9, 88, 100, defaultRatio},
			{0.8, 0.9, 90, 100, defaultRatio},

			{0.85, 0.95, 25, 100, 1},
			{0.85, 0.95, 85, 100, 1},
			{0.85, 0.95, 87, 100, 0.8},
			{0.85, 0.95, 90, 100, 0.5},
			{0.85, 0.95, 93, 100, defaultRatio},
			{0.85, 0.95, 95, 100, defaultRatio},
		}

		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		paramtable.Get().Save(Params.QuotaConfig.GrowingSegmentsSizeProtectionEnabled.Key, "true")
		for _, test := range tests {
			paramtable.Get().Save(Params.QuotaConfig.GrowingSegmentsSizeLowWaterLevel.Key, fmt.Sprintf("%f", test.low))
			paramtable.Get().Save(Params.QuotaConfig.GrowingSegmentsSizeHighWaterLevel.Key, fmt.Sprintf("%f", test.high))
			quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Hms: metricsinfo.HardwareMetrics{
						Memory: test.memTotal,
					},
					Effect: metricsinfo.NodeEffect{
						NodeID:        1,
						CollectionIDs: []int64{1, 2, 3},
					},
					GrowingSegmentsSize: test.growingSize,
				},
			}
			factors := quotaCenter.getGrowingSegmentsSizeFactor()

			for _, factor := range factors {
				assert.True(t, math.Abs(factor-test.expectedFactor) < 0.01)
			}
		}
		paramtable.Get().Reset(Params.QuotaConfig.GrowingSegmentsSizeLowWaterLevel.Key)
		paramtable.Get().Reset(Params.QuotaConfig.GrowingSegmentsSizeHighWaterLevel.Key)
	})

	t.Run("test checkDiskQuota", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.checkDiskQuota(nil)

		checkCollectionLimiter := func(notEquals ...int64) {
			for db, collections := range quotaCenter.writableCollections {
				for collection := range collections {
					limiters := quotaCenter.rateLimiter.GetCollectionLimiters(db, collection).GetLimiters()
					if lo.Contains(notEquals, collection) {
						a, _ := limiters.Get(internalpb.RateType_DMLInsert)
						assert.NotEqual(t, Limit(0), a.Limit())
						c, _ := limiters.Get(internalpb.RateType_DMLDelete)
						assert.NotEqual(t, Limit(0), c.Limit())
					} else {
						a, _ := limiters.Get(internalpb.RateType_DMLInsert)
						assert.Equal(t, Limit(0), a.Limit())
						c, _ := limiters.Get(internalpb.RateType_DMLDelete)
						assert.NotEqual(t, Limit(0), c.Limit())
					}
				}
			}
		}

		checkClusterLimiter := func() {
			root := quotaCenter.rateLimiter.GetRootLimiters().GetLimiters()
			a, _ := root.Get(internalpb.RateType_DMLInsert)
			assert.Equal(t, Limit(0), a.Limit())
			c, _ := root.Get(internalpb.RateType_DMLDelete)
			assert.NotEqual(t, Limit(0), c.Limit())
		}

		// total DiskQuota exceeded
		paramtable.Get().Save(Params.QuotaConfig.DiskQuota.Key, "99")
		paramtable.Get().Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "90")
		quotaCenter.dataCoordMetrics = &metricsinfo.DataCoordQuotaMetrics{
			TotalBinlogSize: 300 * 1024 * 1024,
			CollectionBinlogSize: map[int64]int64{
				1: 100 * 1024 * 1024,
				2: 100 * 1024 * 1024,
				3: 100 * 1024 * 1024,
			},
		}
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.collectionIDToDBID = collectionIDToDBID
		quotaCenter.resetAllCurrentRates()
		quotaCenter.checkDiskQuota(nil)
		checkClusterLimiter()
		paramtable.Get().Reset(Params.QuotaConfig.DiskQuota.Key)
		paramtable.Get().Reset(Params.QuotaConfig.DiskQuotaPerCollection.Key)

		// collection DiskQuota exceeded
		colQuotaBackup := Params.QuotaConfig.DiskQuotaPerCollection.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "30")
		quotaCenter.dataCoordMetrics = &metricsinfo.DataCoordQuotaMetrics{CollectionBinlogSize: map[int64]int64{
			1: 20 * 1024 * 1024, 2: 30 * 1024 * 1024, 3: 60 * 1024 * 1024,
		}}
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.resetAllCurrentRates()
		quotaCenter.checkDiskQuota(nil)
		checkCollectionLimiter(1)
		paramtable.Get().Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, colQuotaBackup)

		// loaded DiskQuota exceeded
		loadedQuotaBackup := Params.QuotaConfig.LoadedDiskQuota.GetValue()
		paramtable.Get().Save(Params.QuotaConfig.LoadedDiskQuota.Key, "99")
		quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
			1: {
				LoadedBinlogSize: 100 * 1024 * 1024, // 100MB
			},
		}
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.resetAllCurrentRates()
		quotaCenter.checkDiskQuota(nil)
		checkClusterLimiter()
		paramtable.Get().Save(Params.QuotaConfig.LoadedDiskQuota.Key, loadedQuotaBackup)
	})

	t.Run("test setRates", func(t *testing.T) {
		pcm.EXPECT().GetProxyCount().Return(1)
		pcm.EXPECT().SetRates(mock.Anything, mock.Anything).Return(nil)
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.resetAllCurrentRates()
		collectionID := int64(1)
		limitNode := quotaCenter.rateLimiter.GetCollectionLimiters(0, collectionID)
		limitNode.GetLimiters().Insert(internalpb.RateType_DMLInsert, ratelimitutil.NewLimiter(100, 100))
		limitNode.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{ErrorCode: commonpb.ErrorCode_MemoryQuotaExhausted})
		limitNode.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToRead, &rlinternal.QuotaStateInfo{ErrorCode: commonpb.ErrorCode_ForceDeny})
		err = quotaCenter.sendRatesToProxy()
		assert.NoError(t, err)
	})

	t.Run("test recordMetrics", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.resetAllCurrentRates()
		collectionID := int64(1)
		limitNode := quotaCenter.rateLimiter.GetCollectionLimiters(0, collectionID)
		limitNode.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{ErrorCode: commonpb.ErrorCode_MemoryQuotaExhausted})
		limitNode.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToRead, &rlinternal.QuotaStateInfo{ErrorCode: commonpb.ErrorCode_ForceDeny})
		quotaCenter.recordMetrics()
	})

	t.Run("test guaranteeMinRate", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: collectionIDToPartitionIDs,
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.readableCollections).Maybe()
		quotaCenter.resetAllCurrentRates()
		minRate := Limit(100)
		collectionID := int64(1)
		limitNode := quotaCenter.rateLimiter.GetCollectionLimiters(0, collectionID)
		limitNode.GetLimiters().Insert(internalpb.RateType_DQLSearch, ratelimitutil.NewLimiter(50, 50))
		quotaCenter.guaranteeMinRate(float64(minRate), internalpb.RateType_DQLSearch, limitNode)
		limiter, _ := limitNode.GetLimiters().Get(internalpb.RateType_DQLSearch)
		assert.EqualValues(t, minRate, limiter.Limit())
	})

	t.Run("test diskAllowance", func(t *testing.T) {
		tests := []struct {
			name            string
			totalDiskQuota  string
			collDiskQuota   string
			totalDiskUsage  int64   // in MB
			collDiskUsage   int64   // in MB
			expectAllowance float64 // in bytes
		}{
			{"test max", "-1", "-1", 100, 100, math.MaxFloat64},
			{"test total quota exceeded", "100", "-1", 100, 100, 0},
			{"test coll quota exceeded", "-1", "20", 100, 20, 0},
			{"test not exceeded", "100", "20", 80, 10, 10 * 1024 * 1024},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				collection := UniqueID(0)
				meta := mockrootcoord.NewIMetaTable(t)
				meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
				meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(nil).Maybe()
				quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
				quotaCenter.resetAllCurrentRates()
				quotaBackup := Params.QuotaConfig.DiskQuota.GetValue()
				colQuotaBackup := Params.QuotaConfig.DiskQuotaPerCollection.GetValue()
				paramtable.Get().Save(Params.QuotaConfig.DiskQuota.Key, test.totalDiskQuota)
				paramtable.Get().Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, test.collDiskQuota)
				quotaCenter.diskMu.Lock()
				quotaCenter.dataCoordMetrics = &metricsinfo.DataCoordQuotaMetrics{}
				quotaCenter.dataCoordMetrics.CollectionBinlogSize = map[int64]int64{collection: test.collDiskUsage * 1024 * 1024}
				quotaCenter.totalBinlogSize = test.totalDiskUsage * 1024 * 1024
				quotaCenter.diskMu.Unlock()
				allowance := quotaCenter.diskAllowance(collection)
				assert.Equal(t, test.expectAllowance, allowance)
				paramtable.Get().Save(Params.QuotaConfig.DiskQuota.Key, quotaBackup)
				paramtable.Get().Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, colQuotaBackup)
			})
		}
	})

	t.Run("test reset current rates", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.readableCollections = map[int64]map[int64][]int64{
			0: {1: {}},
		}
		quotaCenter.writableCollections = map[int64]map[int64][]int64{
			0: {1: {}},
		}
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		quotaCenter.collectionIDToDBID = collectionIDToDBID
		quotaCenter.resetAllCurrentRates()

		limiters := quotaCenter.rateLimiter.GetCollectionLimiters(0, 1).GetLimiters()

		getRate := func(m *typeutil.ConcurrentMap[internalpb.RateType, *ratelimitutil.Limiter], key internalpb.RateType) float64 {
			v, _ := m.Get(key)
			return float64(v.Limit())
		}

		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLInsert), Params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLDelete), Params.QuotaConfig.DMLMaxDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLBulkLoad), Params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.GetAsFloat())
		assert.Equal(t, getRate(limiters, internalpb.RateType_DQLSearch), Params.QuotaConfig.DQLMaxSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, getRate(limiters, internalpb.RateType_DQLQuery), Params.QuotaConfig.DQLMaxQueryRatePerCollection.GetAsFloat())

		meta.ExpectedCalls = nil
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(quotaCenter.writableCollections).Maybe()
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(&model.Collection{
			Properties: []*commonpb.KeyValuePair{
				{
					Key:   common.CollectionInsertRateMaxKey,
					Value: "1",
				},

				{
					Key:   common.CollectionDeleteRateMaxKey,
					Value: "2",
				},

				{
					Key:   common.CollectionBulkLoadRateMaxKey,
					Value: "3",
				},

				{
					Key:   common.CollectionQueryRateMaxKey,
					Value: "4",
				},

				{
					Key:   common.CollectionSearchRateMaxKey,
					Value: "5",
				},
			},
		}, nil)
		quotaCenter.resetAllCurrentRates()
		limiters = quotaCenter.rateLimiter.GetCollectionLimiters(0, 1).GetLimiters()
		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLInsert), float64(1*1024*1024))
		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLDelete), float64(2*1024*1024))
		assert.Equal(t, getRate(limiters, internalpb.RateType_DMLBulkLoad), float64(3*1024*1024))
		assert.Equal(t, getRate(limiters, internalpb.RateType_DQLQuery), float64(4))
		assert.Equal(t, getRate(limiters, internalpb.RateType_DQLSearch), float64(5))
	})

	t.Run("test write cool-off persists across rounds", func(t *testing.T) {
		Params.Save(Params.QuotaConfig.DMLLimitEnabled.Key, "true")
		defer Params.Reset(Params.QuotaConfig.DMLLimitEnabled.Key)
		Params.Save(Params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "100")
		defer Params.Reset(Params.QuotaConfig.DMLMaxInsertRatePerCollection.Key)
		Params.Save(Params.QuotaConfig.TtProtectionEnabled.Key, "true")
		defer Params.Reset(Params.QuotaConfig.TtProtectionEnabled.Key)
		Params.Save(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key, "0.8")
		defer Params.Reset(Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.Key)
		Params.Save(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, "0.9")
		defer Params.Reset(Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key)
		Params.Save(Params.QuotaConfig.FactorChangeThreshold.Key, "0.05")
		defer Params.Reset(Params.QuotaConfig.FactorChangeThreshold.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound).Maybe()
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
		meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(map[int64]map[int64][]int64{0: {1: {}}}).Maybe()
		quotaCenter := NewQuotaCenter(pcm, dc, core.tsoAllocator, meta)
		quotaCenter.collectionIDToDBID = collectionIDToDBID

		baseline := Params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat()
		rounds := []struct {
			memoryUsage uint64  // of 1000, water levels at 800 and 900
			rateRatio   float64 // expected insert rate / baseline
		}{
			{850, 0.5},  // factor 0.5
			{850, 0.5},  // same factor, the throttled rate must survive the limiter reset
			{852, 0.5},  // factor 0.48 is within the threshold of 0.5, keep 0.5
			{870, 0.3},  // factor 0.3
			{804, 0.96}, // factor 0.96
			{700, 1},    // only the time tick factor 1 is left, lift the throttling
		}
		for i, round := range rounds {
			quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
				1: {
					Hms: metricsinfo.HardwareMetrics{MemoryUsage: round.memoryUsage, Memory: 1000},
					// No time tick delay, so the time tick factor is 1 every round.
					Fgm:    metricsinfo.FlowGraphMetric{NumFlowGraph: 1, MinFlowGraphChannel: "dml"},
					Effect: metricsinfo.NodeEffect{NodeID: 1, CollectionIDs: []int64{1}},
				},
			}
			assert.NoError(t, quotaCenter.calculateRates())
			limiter, ok := quotaCenter.rateLimiter.GetCollectionLimiters(0, 1).GetLimiters().Get(internalpb.RateType_DMLInsert)
			assert.True(t, ok)
			assert.InDelta(t, baseline*round.rateRatio, float64(limiter.Limit()), 1, "round %d", i+1)
		}
	})
}

func setAggregateEntityMetricsModeForTest(t *testing.T) {
	t.Helper()
	previousMode := metrics.CollectionLevelMetricsMode()
	metrics.SetCollectionLevelMetricsMode(metrics.CollectionLevelMetricsModeAggregate)
	t.Cleanup(func() {
		metrics.SetCollectionLevelMetricsMode(previousMode)
		metrics.RootCoordNumEntities.Reset()
		metrics.RootCoordIndexedNumEntities.Reset()
	})
}

func TestQuotaCenterAggregatesCollectionEntityMetrics(t *testing.T) {
	setAggregateEntityMetricsModeForTest(t)

	const databaseName = "aggregate-db"
	collections := map[int64]*model.Collection{
		1: {
			DBID:         10,
			CollectionID: 1,
			DBName:       databaseName,
			Name:         "collection-1",
			Fields: []*model.Field{{
				FieldID:  100,
				DataType: schemapb.DataType_FloatVector,
			}},
		},
		2: {
			DBID:         10,
			CollectionID: 2,
			DBName:       databaseName,
			Name:         "collection-2",
			Fields: []*model.Field{{
				FieldID:  100,
				DataType: schemapb.DataType_FloatVector,
			}},
		},
	}

	queryTopology := &metricsinfo.QueryCoordTopology{
		Cluster: metricsinfo.QueryClusterTopology{
			ConnectedNodes: []metricsinfo.QueryNodeInfos{{
				BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 11},
				QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
					Effect: metricsinfo.NodeEffect{NodeID: 11, CollectionIDs: []int64{1, 2}},
				},
				CollectionMetrics: &metricsinfo.QueryNodeCollectionMetrics{
					CollectionRows: map[int64]int64{1: 10, 2: 20},
				},
			}},
		},
	}
	dataTopology := &metricsinfo.DataCoordTopology{
		Cluster: metricsinfo.DataClusterTopology{
			Self: metricsinfo.DataCoordInfos{
				CollectionMetrics: &metricsinfo.DataCoordCollectionMetrics{
					Collections: map[int64]*metricsinfo.DataCoordCollectionInfo{
						1: {
							NumEntitiesTotal: 100,
							IndexInfo: []*metricsinfo.DataCoordIndexInfo{{
								NumEntitiesIndexed: 80,
								IndexName:          "vector-index",
								FieldID:            100,
								IsVectorIndex:      true,
							}},
						},
						2: {
							NumEntitiesTotal: 200,
							IndexInfo: []*metricsinfo.DataCoordIndexInfo{{
								NumEntitiesIndexed: 160,
								IndexName:          "vector-index",
								FieldID:            100,
								IsVectorIndex:      true,
							}},
						},
					},
				},
			},
			ConnectedDataNodes: []metricsinfo.DataNodeInfos{{
				BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 12},
				QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
					Effect: metricsinfo.NodeEffect{NodeID: 12},
				},
			}},
		},
	}

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(queryTopology, nil).Once()
	mixCoord.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(dataTopology, nil).Once()
	proxyManager := proxyutil.NewMockProxyClientManager(t)
	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, collectionID int64) (*model.Collection, error) {
			return collections[collectionID], nil
		}).Times(4)
	meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{{
		ID:   10,
		Name: databaseName,
	}}, nil).Once()

	quotaCenter := NewQuotaCenter(proxyManager, mixCoord, nil, meta)
	require.NoError(t, quotaCenter.collectMetrics())
	assert.Empty(t, quotaCenter.writableCollections)
	assert.Equal(t, float64(30), testutil.ToFloat64(
		metrics.RootCoordNumEntities.WithLabelValues(databaseName, metrics.AllLabel, metrics.LoadedLabel)))
	assert.Equal(t, float64(300), testutil.ToFloat64(
		metrics.RootCoordNumEntities.WithLabelValues(databaseName, metrics.AllLabel, metrics.TotalLabel)))
	assert.Equal(t, float64(240), testutil.ToFloat64(
		metrics.RootCoordIndexedNumEntities.WithLabelValues(
			databaseName, metrics.AllLabel, "vector-index", "true")))
	// Aggregate mode exports no per-collection series, so it must not hold memory
	// for each collection to track them.
	assert.Nil(t, quotaCenter.publishedTotals)
	assert.Nil(t, quotaCenter.publishedIndexes)
}

func TestQuotaCenterReportsTotalEntityMetricsWithoutDataNodes(t *testing.T) {
	for _, mode := range []string{metrics.CollectionLevelMetricsModeFull, metrics.CollectionLevelMetricsModeAggregate} {
		t.Run(mode, func(t *testing.T) {
			previousMode := metrics.CollectionLevelMetricsMode()
			metrics.SetCollectionLevelMetricsMode(mode)
			metrics.RootCoordNumEntities.Reset()
			t.Cleanup(func() {
				metrics.SetCollectionLevelMetricsMode(previousMode)
				metrics.RootCoordNumEntities.Reset()
				metrics.RootCoordIndexedNumEntities.Reset()
			})

			const databaseName = "test-db"
			mixCoord := mocks.NewMixCoord(t)
			mixCoord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).
				Return(&metricsinfo.QueryCoordTopology{}, nil).Once()
			mixCoord.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).
				Return(&metricsinfo.DataCoordTopology{
					Cluster: metricsinfo.DataClusterTopology{
						Self: metricsinfo.DataCoordInfos{
							CollectionMetrics: &metricsinfo.DataCoordCollectionMetrics{
								Collections: map[int64]*metricsinfo.DataCoordCollectionInfo{
									1: {NumEntitiesTotal: 100},
									2: {NumEntitiesTotal: 0},
									3: {NumEntitiesTotal: 200},
								},
							},
						},
					},
				}, nil).Once()
			meta := mockrootcoord.NewIMetaTable(t)
			meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, collectionID int64) (*model.Collection, error) {
					if collectionID == 3 {
						return nil, merr.ErrCollectionNotFound
					}
					return &model.Collection{
						DBID:         10,
						DBName:       databaseName,
						CollectionID: collectionID,
						Name:         fmt.Sprintf("collection-%d", collectionID),
					}, nil
				}).Times(3)
			meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, nil).Once()

			quotaCenter := NewQuotaCenter(proxyutil.NewMockProxyClientManager(t), mixCoord, nil, meta)
			require.NoError(t, quotaCenter.collectMetrics())
			assert.Empty(t, quotaCenter.writableCollections)
			if mode == metrics.CollectionLevelMetricsModeAggregate {
				require.Equal(t, 1, testutil.CollectAndCount(metrics.RootCoordNumEntities))
				assert.Equal(t, float64(100), testutil.ToFloat64(
					metrics.RootCoordNumEntities.WithLabelValues(databaseName, metrics.AllLabel, metrics.TotalLabel)))
			} else {
				require.Equal(t, 2, testutil.CollectAndCount(metrics.RootCoordNumEntities))
				assert.Equal(t, float64(100), testutil.ToFloat64(
					metrics.RootCoordNumEntities.WithLabelValues(databaseName, "collection-1", metrics.TotalLabel)))
				assert.Zero(t, testutil.ToFloat64(
					metrics.RootCoordNumEntities.WithLabelValues(databaseName, "collection-2", metrics.TotalLabel)))
			}
		})
	}
}

// gaugeSeriesForTest returns the exported series of a gauge, keyed by the given
// labels joined with ",". Series that do not carry all of match are left out.
func gaugeSeriesForTest(t *testing.T, gauge prometheus.Collector, match map[string]string, keys ...string) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	go func() {
		defer close(ch)
		gauge.Collect(ch)
	}()
	series := make(map[string]float64)
	for metric := range ch {
		var value dto.Metric
		require.NoError(t, metric.Write(&value))
		labels := make(map[string]string)
		for _, label := range value.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if lo.EveryBy(lo.Entries(match), func(e lo.Entry[string, string]) bool { return labels[e.Key] == e.Value }) {
			key := strings.Join(lo.Map(keys, func(key string, _ int) string { return labels[key] }), ",")
			series[key] = value.GetGauge().GetValue()
		}
	}
	return series
}

// totalEntitySeries returns the exported total entity gauges by collection.
func totalEntitySeries(t *testing.T) map[string]float64 {
	t.Helper()
	return gaugeSeriesForTest(t, metrics.RootCoordNumEntities, map[string]string{"status": metrics.TotalLabel}, "collection_name")
}

// indexedEntitySeries returns the exported indexed entity gauges by collection,
// index and whether it is a vector index.
func indexedEntitySeries(t *testing.T) map[string]float64 {
	t.Helper()
	return gaugeSeriesForTest(t, metrics.RootCoordIndexedNumEntities, nil, "collection_name", "index_name", "is_vector_index")
}

func resetEntityMetricsForTest(t *testing.T) {
	t.Helper()
	reset := func() {
		metrics.RootCoordNumEntities.Reset()
		metrics.RootCoordIndexedNumEntities.Reset()
	}
	reset()
	t.Cleanup(reset)
}

// quotaMetaWithNamesForTest names the collections of quotaMetaForTest c100, c101...
func quotaMetaWithNamesForTest(collections int) *MetaTable {
	meta := quotaMetaForTest(collections)
	for id, coll := range meta.collID2Meta {
		coll.DBName = "quota"
		coll.Name = fmt.Sprintf("c%d", id)
	}
	return meta
}

func TestQuotaCenterRemovesStaleEntityMetrics(t *testing.T) {
	type entities map[int64]*metricsinfo.DataCoordCollectionInfo
	vectorIndex := func(rows int64) *metricsinfo.DataCoordIndexInfo {
		return &metricsinfo.DataCoordIndexInfo{IndexName: "vec", IsVectorIndex: true, NumEntitiesIndexed: rows}
	}
	scalarIndex := func(rows int64) *metricsinfo.DataCoordIndexInfo {
		return &metricsinfo.DataCoordIndexInfo{IndexName: "id", NumEntitiesIndexed: rows}
	}
	for _, tc := range []struct {
		name            string
		change          func(meta *MetaTable, reported entities)
		err             error
		expected        map[string]float64
		expectedIndexed map[string]float64
	}{
		{
			name: "dropped collection",
			change: func(meta *MetaTable, reported entities) {
				delete(meta.collID2Meta, 100)
				delete(reported, 100)
			},
			expected:        map[string]float64{"c101": 2000},
			expectedIndexed: map[string]float64{"c101,vec,true": 1500},
		},
		{
			name: "dropped collection still counted by DataCoord",
			change: func(meta *MetaTable, _ entities) {
				delete(meta.collID2Meta, 100)
			},
			expected:        map[string]float64{"c101": 2000},
			expectedIndexed: map[string]float64{"c101,vec,true": 1500},
		},
		{
			name: "renamed collection",
			change: func(meta *MetaTable, _ entities) {
				renamed := meta.collID2Meta[100].Clone()
				renamed.Name = "renamed"
				meta.collID2Meta[100] = renamed
			},
			expected:        map[string]float64{"renamed": 1000, "c101": 2000},
			expectedIndexed: map[string]float64{"renamed,vec,true": 800, "renamed,id,false": 0, "c101,vec,true": 1500},
		},
		{
			name: "collection without segments left",
			change: func(_ *MetaTable, reported entities) {
				delete(reported, 100)
			},
			expected:        map[string]float64{"c101": 2000},
			expectedIndexed: map[string]float64{"c101,vec,true": 1500},
		},
		{
			name: "collection recreated with the same name",
			change: func(meta *MetaTable, reported entities) {
				recreated := meta.collID2Meta[100].Clone()
				recreated.CollectionID = 200
				delete(meta.collID2Meta, 100)
				meta.collID2Meta[200] = recreated
				delete(reported, 100)
				reported[200] = &metricsinfo.DataCoordCollectionInfo{
					NumEntitiesTotal: 5, IndexInfo: []*metricsinfo.DataCoordIndexInfo{vectorIndex(3)},
				}
			},
			expected:        map[string]float64{"c100": 5, "c101": 2000},
			expectedIndexed: map[string]float64{"c100,vec,true": 3, "c101,vec,true": 1500},
		},
		{
			name: "dropped index",
			change: func(_ *MetaTable, reported entities) {
				reported[100] = &metricsinfo.DataCoordCollectionInfo{
					NumEntitiesTotal: 1000, IndexInfo: []*metricsinfo.DataCoordIndexInfo{scalarIndex(1000)},
				}
			},
			expected:        map[string]float64{"c100": 1000, "c101": 2000},
			expectedIndexed: map[string]float64{"c100,id,false": 1000, "c101,vec,true": 1500},
		},
		{
			name: "failed refresh keeps the last values",
			change: func(_ *MetaTable, reported entities) {
				delete(reported, 100)
			},
			err:             merr.ErrServiceNotReady,
			expected:        map[string]float64{"c100": 1000, "c101": 2000},
			expectedIndexed: map[string]float64{"c100,vec,true": 800, "c100,id,false": 0, "c101,vec,true": 1500},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetEntityMetricsForTest(t)

			meta := quotaMetaWithNamesForTest(2)
			reported := entities{
				100: {NumEntitiesTotal: 1000, IndexInfo: []*metricsinfo.DataCoordIndexInfo{vectorIndex(800), scalarIndex(0)}},
				101: {NumEntitiesTotal: 2000, IndexInfo: []*metricsinfo.DataCoordIndexInfo{vectorIndex(1500)}},
			}
			var topologyErr error
			mixCoord := mocks.NewMixCoord(t)
			mixCoord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).
				Return(&metricsinfo.QueryCoordTopology{}, nil)
			mixCoord.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).
				RunAndReturn(func(context.Context, *milvuspb.GetMetricsRequest) (*metricsinfo.DataCoordTopology, error) {
					return &metricsinfo.DataCoordTopology{
						Cluster: metricsinfo.DataClusterTopology{
							Self: metricsinfo.DataCoordInfos{
								CollectionMetrics: &metricsinfo.DataCoordCollectionMetrics{Collections: maps.Clone(reported)},
							},
						},
					}, topologyErr
				})
			quotaCenter := NewQuotaCenter(proxyutil.NewMockProxyClientManager(t), mixCoord, nil, meta)
			t.Cleanup(quotaCenter.cancel)

			require.NoError(t, quotaCenter.collectMetrics())
			require.Equal(t, map[string]float64{"c100": 1000, "c101": 2000}, totalEntitySeries(t))
			require.Equal(t, map[string]float64{"c100,vec,true": 800, "c100,id,false": 0, "c101,vec,true": 1500}, indexedEntitySeries(t))

			tc.change(meta, reported)
			topologyErr = tc.err
			require.ErrorIs(t, quotaCenter.collectMetrics(), tc.err)
			require.Equal(t, tc.expected, totalEntitySeries(t))
			require.Equal(t, tc.expectedIndexed, indexedEntitySeries(t))
		})
	}
}

func TestQuotaCenterKeepsAggregateEntityMetricsOnFailedRefresh(t *testing.T) {
	setAggregateEntityMetricsModeForTest(t)

	const databaseName = "aggregate-db"
	metrics.RootCoordNumEntities.WithLabelValues(databaseName, metrics.AllLabel, metrics.LoadedLabel).Set(30)

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock error")).Once()
	mixCoord.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock error")).Once()
	proxyManager := proxyutil.NewMockProxyClientManager(t)
	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, nil).Once()

	quotaCenter := NewQuotaCenter(proxyManager, mixCoord, nil, meta)
	require.Error(t, quotaCenter.collectMetrics())
	assert.Equal(t, float64(30), testutil.ToFloat64(
		metrics.RootCoordNumEntities.WithLabelValues(databaseName, metrics.AllLabel, metrics.LoadedLabel)))
}

// A collection that is neither loaded nor has a healthy segment is named by no
// node metric, but the WAL lag check still covers it through its pchannel. Its
// DB must come from RootCoord meta, or the write deny is never applied to it.
func TestQuotaCenterDeniesWritingToWALLaggingCollectionWithoutMetrics(t *testing.T) {
	paramtable.Init()
	for key, value := range map[string]string{
		Params.QuotaConfig.DMLLimitEnabled.Key:     "true",
		Params.QuotaConfig.TtProtectionEnabled.Key: "true",
		Params.QuotaConfig.MaxTimeTickDelay.Key:    "10.0",
		Params.QuotaConfig.ForceDenyWriting.Key:    "false",
	} {
		paramtable.Get().Save(key, value)
		defer paramtable.Get().Reset(key)
	}

	const (
		dbID         = int64(1)
		collectionID = int64(100)
		pchannel     = "quota-dml_0"
	)
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{fmt.Sprintf("%s_%dv0", pchannel, collectionID)})
	t.Cleanup(channel.ResetStaticPChannelStatsManager)

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(map[int64]map[int64][]int64{
		dbID: {collectionID: {1000}},
	})
	meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, collectionID).
		Return(&model.Collection{CollectionID: collectionID, DBID: dbID}, nil).Maybe()
	meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).Return(nil, merr.ErrDatabaseNotFound).Maybe()

	alloc := newMockTsoAllocator()
	walTimeTick := tsoutil.ComposeTSByTime(time.Now())
	alloc.GenerateTSOF = func(count uint32) (typeutil.Timestamp, error) {
		return tsoutil.ComposeTSByTime(time.Now().Add(time.Minute)), nil
	}
	quotaCenter := NewQuotaCenter(proxyutil.NewMockProxyClientManager(t), mocks.NewMixCoord(t), alloc, meta)
	// Only a streaming node reports, and only its WAL lag: no collection IDs.
	quotaCenter.queryNodeMetrics = map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics{
		1: {StreamingQuota: &metricsinfo.StreamingQuotaMetrics{WALs: []metricsinfo.WALMetrics{
			{Channel: types.ChannelID{Name: pchannel}, RecoveryTimeTick: walTimeTick},
		}}},
	}

	require.NoError(t, quotaCenter.resetAllCurrentRates())
	gotDBID, ok := quotaCenter.collectionIDToDBID.Get(collectionID)
	require.True(t, ok)
	assert.Equal(t, dbID, gotDBID)

	require.NoError(t, quotaCenter.calculateWriteRates())
	limiter := quotaCenter.rateLimiter.GetCollectionLimiters(dbID, collectionID)
	require.NotNil(t, limiter)
	state, ok := limiter.GetQuotaStates().Get(milvuspb.QuotaState_DenyToWrite)
	require.True(t, ok)
	assert.Equal(t, commonpb.ErrorCode_TimeTickLongDelay, state.ErrorCode)
}

func TestQuotaCenterRecordMetricsFallsBackToCollectionID(t *testing.T) {
	paramtable.Init()

	const (
		dbID         = int64(1)
		collectionID = int64(100)
	)
	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(map[int64]map[int64][]int64{
		dbID: {collectionID: nil},
	})
	meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, collectionID).
		Return(&model.Collection{CollectionID: collectionID, DBID: dbID}, nil).Maybe()

	quotaCenter := NewQuotaCenter(proxyutil.NewMockProxyClientManager(t), mocks.NewMixCoord(t), newMockTsoAllocator(), meta)
	require.NoError(t, quotaCenter.resetAllCurrentRates())
	limiter := quotaCenter.rateLimiter.GetCollectionLimiters(dbID, collectionID)
	require.NotNil(t, limiter)
	limiter.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{
		ErrorCode: commonpb.ErrorCode_TimeTickLongDelay,
	})

	quotaCenter.recordMetrics()
	assert.Equal(t, 1.0, testutil.ToFloat64(metrics.RootCoordQuotaStates.WithLabelValues(
		commonpb.ErrorCode_TimeTickLongDelay.String(), "collection_id_100")))
}

type QuotaCenterSuite struct {
	testutils.PromMetricsSuite

	core *Core

	pcm  *proxyutil.MockProxyClientManager
	qc   *mocks.MixCoord
	meta *mockrootcoord.IMetaTable
}

func (s *QuotaCenterSuite) SetupSuite() {
	paramtable.Init()

	var err error
	s.core, err = NewCore(context.Background())

	s.Require().NoError(err)
}

func (s *QuotaCenterSuite) SetupTest() {
	s.pcm = proxyutil.NewMockProxyClientManager(s.T())
	s.qc = mocks.NewMixCoord(s.T())
	s.meta = mockrootcoord.NewIMetaTable(s.T())
}

func (s *QuotaCenterSuite) getEmptyQCTopology() *metricsinfo.QueryCoordTopology {
	return &metricsinfo.QueryCoordTopology{
		Cluster: metricsinfo.QueryClusterTopology{},
	}
}

func (s *QuotaCenterSuite) getEmptyDCTopology() *metricsinfo.DataCoordTopology {
	return &metricsinfo.DataCoordTopology{
		Cluster: metricsinfo.DataClusterTopology{},
	}
}

func (s *QuotaCenterSuite) TestSyncMetricsSuccess() {
	pcm := s.pcm
	qc := s.qc
	meta := s.meta
	core := s.core

	call := meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
		{
			ID:   1,
			Name: "default",
		},
	}, nil)
	defer call.Unset()

	s.Run("querycoord_cluster", func() {
		qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(s.getEmptyDCTopology(), nil).Once()

		qcTopology := &metricsinfo.QueryCoordTopology{
			Cluster: metricsinfo.QueryClusterTopology{
				ConnectedNodes: []metricsinfo.QueryNodeInfos{
					{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 1}, QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{Effect: metricsinfo.NodeEffect{NodeID: 1, CollectionIDs: []int64{100, 200}}}},
					{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 2}, QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{Effect: metricsinfo.NodeEffect{NodeID: 2, CollectionIDs: []int64{200, 300}}}},
				},
			},
		}

		qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(qcTopology, nil).Once()
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, i int64) (*model.Collection, error) {
			return &model.Collection{CollectionID: i, DBID: 1}, nil
		}).Times(3)

		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)

		err := quotaCenter.collectMetrics()
		s.Require().NoError(err)

		s.ElementsMatch([]int64{100, 200, 300}, lo.Keys(quotaCenter.readableCollections[1]))
		nodes := lo.Keys(quotaCenter.queryNodeMetrics)
		s.ElementsMatch([]int64{1, 2}, nodes)
	})

	s.Run("datacoord_cluster", func() {
		qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(s.getEmptyQCTopology(), nil).Once()

		dcTopology := &metricsinfo.DataCoordTopology{
			Cluster: metricsinfo.DataClusterTopology{
				ConnectedDataNodes: []metricsinfo.DataNodeInfos{
					{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 1}, QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{Effect: metricsinfo.NodeEffect{NodeID: 1, CollectionIDs: []int64{100, 200}}}},
					{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 2}, QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{Effect: metricsinfo.NodeEffect{NodeID: 2, CollectionIDs: []int64{200, 300}}}},
				},
			},
		}

		qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(dcTopology, nil).Once()
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, i int64) (*model.Collection, error) {
			return &model.Collection{CollectionID: i, DBID: 1}, nil
		}).Times(3)

		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)

		err := quotaCenter.collectMetrics()
		s.Require().NoError(err)

		s.ElementsMatch([]int64{100, 200, 300}, lo.Keys(quotaCenter.writableCollections[1]))
		nodes := lo.Keys(quotaCenter.dataNodeMetrics)
		s.ElementsMatch([]int64{1, 2}, nodes)
	})
}

func (s *QuotaCenterSuite) TestSyncMetricsFailure() {
	pcm := s.pcm
	qc := s.qc
	meta := s.meta
	core := s.core
	call := meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
		{
			ID:   1,
			Name: "default",
		},
	}, nil)
	defer call.Unset()

	s.Run("querycoord_failure", func() {
		qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(s.getEmptyDCTopology(), nil).Once()
		qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mock")).Once()

		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)

		err := quotaCenter.collectMetrics()
		s.Error(err)
	})

	s.Run("datacoord_failure", func() {
		qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(s.getEmptyQCTopology(), nil).Once()

		qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(nil, errors.New("mocked")).Once()

		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
		err := quotaCenter.collectMetrics()
		s.Error(err)
	})
}

func (s *QuotaCenterSuite) TestNodeOffline() {
	pcm := s.pcm
	qc := s.qc
	meta := s.meta
	core := s.core

	call := meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, i int64) (*model.Collection, error) {
		return &model.Collection{CollectionID: i, DBID: 1}, nil
	}).Maybe()
	defer call.Unset()

	dbCall := meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
		{
			ID:   1,
			Name: "default",
		},
	}, nil)
	defer dbCall.Unset()

	metrics.RootCoordTtDelay.Reset()
	Params.Save(Params.QuotaConfig.TtProtectionEnabled.Key, "true")
	defer Params.Reset(Params.QuotaConfig.TtProtectionEnabled.Key)

	// qc first time
	qcMetrics := &metricsinfo.QueryCoordTopology{
		Cluster: metricsinfo.QueryClusterTopology{
			ConnectedNodes: []metricsinfo.QueryNodeInfos{
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 1},
					QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
						Fgm: metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{
							NodeID: 1, CollectionIDs: []int64{100, 200},
						},
					},
				},
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 2},
					QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
						Fgm: metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{
							NodeID: 2, CollectionIDs: []int64{100, 200},
						},
					},
				},
			},
		},
	}

	qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(qcMetrics, nil).Once()

	// dc first time
	dcMetrics := &metricsinfo.DataCoordTopology{
		Cluster: metricsinfo.DataClusterTopology{
			ConnectedDataNodes: []metricsinfo.DataNodeInfos{
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 3},
					QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
						Fgm:    metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{NodeID: 3, CollectionIDs: []int64{100, 200}},
					},
				},
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 4},
					QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
						Fgm:    metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{NodeID: 4, CollectionIDs: []int64{200, 300}},
					},
				},
			},
		},
	}

	qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(dcMetrics, nil).Once()

	quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
	err := quotaCenter.collectMetrics()
	s.Require().NoError(err)

	quotaCenter.getTimeTickDelayFactor(tsoutil.ComposeTSByTime(time.Now()))

	s.CollectCntEqual(metrics.RootCoordTtDelay, 4)

	// qc second time
	qcMetrics = &metricsinfo.QueryCoordTopology{
		Cluster: metricsinfo.QueryClusterTopology{
			ConnectedNodes: []metricsinfo.QueryNodeInfos{
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 2},
					QuotaMetrics: &metricsinfo.QueryNodeQuotaMetrics{
						Fgm:    metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{NodeID: 2, CollectionIDs: []int64{200, 300}},
					},
				},
			},
		},
	}

	qc.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(qcMetrics, nil).Once()

	// dc second time
	dcMetrics = &metricsinfo.DataCoordTopology{
		Cluster: metricsinfo.DataClusterTopology{
			ConnectedDataNodes: []metricsinfo.DataNodeInfos{
				{
					BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 4},
					QuotaMetrics: &metricsinfo.DataNodeQuotaMetrics{
						Fgm:    metricsinfo.FlowGraphMetric{NumFlowGraph: 2, MinFlowGraphChannel: "dml_0"},
						Effect: metricsinfo.NodeEffect{NodeID: 2, CollectionIDs: []int64{200, 300}},
					},
				},
			},
		},
	}

	qc.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(dcMetrics, nil).Once()

	err = quotaCenter.collectMetrics()
	s.Require().NoError(err)

	quotaCenter.getTimeTickDelayFactor(tsoutil.ComposeTSByTime(time.Now()))
	s.CollectCntEqual(metrics.RootCoordTtDelay, 2)
}

func TestQuotaCenterSuite(t *testing.T) {
	suite.Run(t, new(QuotaCenterSuite))
}

func TestUpdateLimiter(t *testing.T) {
	t.Run("nil node", func(t *testing.T) {
		updateLimiter(nil, nil, &LimiterRange{
			RateScope: internalpb.RateScope_Collection,
			OpType:    dql,
		})
	})

	t.Run("normal op", func(t *testing.T) {
		node := rlinternal.NewRateLimiterNode(internalpb.RateScope_Collection)
		node.GetLimiters().Insert(internalpb.RateType_DQLSearch, ratelimitutil.NewLimiter(5, 5))
		newLimit := ratelimitutil.NewLimiter(10, 10)
		updateLimiter(node, newLimit, &LimiterRange{
			RateScope: internalpb.RateScope_Collection,
			OpType:    dql,
		})

		searchLimit, _ := node.GetLimiters().Get(internalpb.RateType_DQLSearch)
		assert.Equal(t, Limit(10), searchLimit.Limit())
	})
}

func TestGetRateType(t *testing.T) {
	t.Run("invalid rate type", func(t *testing.T) {
		assert.Panics(t, func() {
			getRateTypes(internalpb.RateScope(100), ddl)
		})
	})

	t.Run("ddl cluster scope", func(t *testing.T) {
		a := getRateTypes(internalpb.RateScope_Cluster, ddl)
		assert.Equal(t, 5, a.Len())
	})

	t.Run("ddl cluster scope", func(t *testing.T) {
		a := getRateTypes(internalpb.RateScope_Cluster, allOps)
		assert.Equal(t, 11, a.Len())
	})
}

func TestResetAllCurrentRates(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	qc := mocks.NewMixCoord(t)
	meta := mockrootcoord.NewIMetaTable(t)
	pcm := proxyutil.NewMockProxyClientManager(t)
	core, _ := NewCore(ctx)
	core.tsoAllocator = newMockTsoAllocator()

	meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))

	quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
	quotaCenter.readableCollections = map[int64]map[int64][]int64{
		1: {},
	}
	quotaCenter.writableCollections = map[int64]map[int64][]int64{
		2: {
			100: []int64{},
		},
	}
	meta.EXPECT().ListAllAvailPartitions(mock.Anything).Return(map[int64]map[int64][]int64{
		1: {},
		2: {
			100: []int64{},
		},
	}).Maybe()
	err := quotaCenter.resetAllCurrentRates()
	assert.NoError(t, err)

	db1 := quotaCenter.rateLimiter.GetDatabaseLimiters(1)
	assert.NotNil(t, db1)
	db2 := quotaCenter.rateLimiter.GetDatabaseLimiters(2)
	assert.NotNil(t, db2)
	collection := quotaCenter.rateLimiter.GetCollectionLimiters(2, 100)
	assert.NotNil(t, collection)
}

func newQuotaCenterForTesting(t *testing.T, ctx context.Context, meta IMetaTable) *QuotaCenter {
	qc := mocks.NewMixCoord(t)
	pcm := proxyutil.NewMockProxyClientManager(t)
	core, _ := NewCore(ctx)
	core.tsoAllocator = newMockTsoAllocator()
	quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
	quotaCenter.rateLimiter.GetRootLimiters().GetLimiters().Insert(internalpb.RateType_DMLInsert, ratelimitutil.NewLimiter(500, 500))
	quotaCenter.rateLimiter.GetOrCreatePartitionLimiters(1, 10, 100,
		newParamLimiterFunc(internalpb.RateScope_Database, allOps),
		newParamLimiterFunc(internalpb.RateScope_Collection, allOps),
		newParamLimiterFunc(internalpb.RateScope_Partition, allOps),
	)
	quotaCenter.rateLimiter.GetOrCreatePartitionLimiters(1, 10, 101,
		newParamLimiterFunc(internalpb.RateScope_Database, allOps),
		newParamLimiterFunc(internalpb.RateScope_Collection, allOps),
		newParamLimiterFunc(internalpb.RateScope_Partition, allOps),
	)
	quotaCenter.rateLimiter.GetOrCreatePartitionLimiters(2, 20, 200,
		newParamLimiterFunc(internalpb.RateScope_Database, allOps),
		newParamLimiterFunc(internalpb.RateScope_Collection, allOps),
		newParamLimiterFunc(internalpb.RateScope_Partition, allOps),
	)
	quotaCenter.rateLimiter.GetOrCreatePartitionLimiters(2, 30, 300,
		newParamLimiterFunc(internalpb.RateScope_Database, allOps),
		newParamLimiterFunc(internalpb.RateScope_Collection, allOps),
		newParamLimiterFunc(internalpb.RateScope_Partition, allOps),
	)
	quotaCenter.rateLimiter.GetOrCreatePartitionLimiters(4, 40, 400,
		newParamLimiterFunc(internalpb.RateScope_Database, allOps),
		newParamLimiterFunc(internalpb.RateScope_Collection, allOps),
		newParamLimiterFunc(internalpb.RateScope_Partition, allOps),
	)

	quotaCenter.dataCoordMetrics = &metricsinfo.DataCoordQuotaMetrics{
		TotalBinlogSize: 200 * 1024 * 1024,
		CollectionBinlogSize: map[int64]int64{
			10: 15 * 1024 * 1024,
			20: 6 * 1024 * 1024,
			30: 6 * 1024 * 1024,
			40: 4 * 1024 * 1024,
		},
		PartitionsBinlogSize: map[int64]map[int64]int64{
			10: {
				100: 10 * 1024 * 1024,
				101: 5 * 1024 * 1024,
			},
			20: {
				200: 6 * 1024 * 1024,
			},
			30: {
				300: 6 * 1024 * 1024,
			},
			40: {
				400: 4 * 1024 * 1024,
			},
		},
	}
	quotaCenter.collectionIDToDBID = typeutil.NewConcurrentMap[int64, int64]()
	quotaCenter.collectionIDToDBID.Insert(10, 1)
	quotaCenter.collectionIDToDBID.Insert(20, 2)
	quotaCenter.collectionIDToDBID.Insert(30, 2)
	quotaCenter.collectionIDToDBID.Insert(40, 4)
	return quotaCenter
}

func TestCheckDiskQuota(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	t.Run("disk quota check disable", func(t *testing.T) {
		qc := mocks.NewMixCoord(t)
		meta := mockrootcoord.NewIMetaTable(t)
		pcm := proxyutil.NewMockProxyClientManager(t)
		core, _ := NewCore(ctx)
		core.tsoAllocator = newMockTsoAllocator()
		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)

		Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "false")
		defer Params.Reset(Params.QuotaConfig.DiskProtectionEnabled.Key)
		err := quotaCenter.checkDiskQuota(nil)
		assert.NoError(t, err)
	})

	t.Run("disk quota check enable", func(t *testing.T) {
		diskQuotaStr := "10"
		Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "true")
		defer Params.Reset(Params.QuotaConfig.DiskProtectionEnabled.Key)
		Params.Save(Params.QuotaConfig.DiskQuota.Key, "150")
		defer Params.Reset(Params.QuotaConfig.DiskQuota.Key)
		Params.Save(Params.QuotaConfig.DiskQuotaPerDB.Key, diskQuotaStr)
		defer Params.Reset(Params.QuotaConfig.DiskQuotaPerDB.Key)
		Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, diskQuotaStr)
		defer Params.Reset(Params.QuotaConfig.DiskQuotaPerCollection.Key)
		Params.Save(Params.QuotaConfig.DiskQuotaPerPartition.Key, diskQuotaStr)
		defer Params.Reset(Params.QuotaConfig.DiskQuotaPerPartition.Key)

		Params.Save(Params.QuotaConfig.DMLLimitEnabled.Key, "true")
		defer Params.Reset(Params.QuotaConfig.DMLLimitEnabled.Key)
		Params.Save(Params.QuotaConfig.DMLMaxInsertRate.Key, "10")
		defer Params.Reset(Params.QuotaConfig.DMLMaxInsertRate.Key)
		Params.Save(Params.QuotaConfig.DMLMaxInsertRatePerDB.Key, "10")
		defer Params.Reset(Params.QuotaConfig.DMLMaxInsertRatePerDB.Key)
		Params.Save(Params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "10")
		defer Params.Reset(Params.QuotaConfig.DMLMaxInsertRatePerCollection.Key)
		Params.Save(Params.QuotaConfig.DMLMaxInsertRatePerPartition.Key, "10")
		defer Params.Reset(Params.QuotaConfig.DMLMaxInsertRatePerPartition.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		meta.EXPECT().GetDatabaseByID(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, i int64, u uint64) (*model.Database, error) {
				if i == 4 {
					return &model.Database{
						ID:   1,
						Name: "db4",
						Properties: []*commonpb.KeyValuePair{
							{
								Key:   common.DatabaseDiskQuotaKey,
								Value: "2",
							},
						},
					}, nil
				}
				return nil, errors.New("mock error")
			}).Maybe()
		quotaCenter := newQuotaCenterForTesting(t, ctx, meta)

		checkRate := func(rateNode *rlinternal.RateLimiterNode, expectValue float64) {
			insertRate, ok := rateNode.GetLimiters().Get(internalpb.RateType_DMLInsert)
			assert.True(t, ok)
			assert.EqualValues(t, expectValue, insertRate.Limit())
		}

		diskQuota, err := strconv.ParseFloat(diskQuotaStr, 64)
		assert.NoError(t, err)
		configQuotaValue := 1024 * 1024 * diskQuota

		{
			err := quotaCenter.checkDiskQuota(nil)
			assert.NoError(t, err)
			checkRate(quotaCenter.rateLimiter.GetRootLimiters(), 0)
		}

		{
			Params.Save(Params.QuotaConfig.DiskQuota.Key, "999")
			err := quotaCenter.checkDiskQuota(nil)
			assert.NoError(t, err)
			checkRate(quotaCenter.rateLimiter.GetDatabaseLimiters(1), 0)
			checkRate(quotaCenter.rateLimiter.GetDatabaseLimiters(2), 0)
			checkRate(quotaCenter.rateLimiter.GetDatabaseLimiters(4), 0)
			checkRate(quotaCenter.rateLimiter.GetCollectionLimiters(1, 10), 0)
			checkRate(quotaCenter.rateLimiter.GetCollectionLimiters(2, 20), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetCollectionLimiters(2, 30), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetCollectionLimiters(4, 40), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetPartitionLimiters(1, 10, 100), 0)
			checkRate(quotaCenter.rateLimiter.GetPartitionLimiters(1, 10, 101), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetPartitionLimiters(2, 20, 200), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetPartitionLimiters(2, 30, 300), configQuotaValue)
			checkRate(quotaCenter.rateLimiter.GetPartitionLimiters(4, 40, 400), configQuotaValue)
		}
	})
}

func TestQuotaCenterGetQuotaMetrics(t *testing.T) {
	proxyMetrics := &metricsinfo.ProxyQuotaMetrics{
		Rms:          []metricsinfo.RateMetric{{Label: "search", Rate: 12}},
		QueueMetrics: []metricsinfo.TaskQueueMetrics{{Type: "query", PendingCount: 3}},
	}
	response, err := metricsinfo.MarshalComponentInfos(&metricsinfo.ProxyInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 5},
		QuotaMetrics:       proxyMetrics,
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		responses   []*milvuspb.GetMetricsResponse
		fetchErr    error
		wantProxies map[int64]*metricsinfo.ProxyQuotaMetrics
	}{
		{
			name:        "available",
			responses:   []*milvuspb.GetMetricsResponse{{Status: merr.Success(), Response: response}},
			wantProxies: map[int64]*metricsinfo.ProxyQuotaMetrics{5: proxyMetrics},
		},
		{
			name:        "unavailable",
			fetchErr:    merr.ErrServiceNotReady,
			wantProxies: map[int64]*metricsinfo.ProxyQuotaMetrics{},
		},
		{
			name:        "deadline exceeded",
			fetchErr:    context.DeadlineExceeded,
			wantProxies: map[int64]*metricsinfo.ProxyQuotaMetrics{},
		},
		{
			name:        "malformed response",
			responses:   []*milvuspb.GetMetricsResponse{{Status: merr.Success(), Response: "invalid JSON"}},
			wantProxies: map[int64]*metricsinfo.ProxyQuotaMetrics{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proxies := proxyutil.NewMockProxyClientManager(t)
			quotaCenter := &QuotaCenter{
				proxies:          proxies,
				queryNodeMetrics: map[int64]*metricsinfo.QueryNodeQuotaMetrics{1: {LoadedBinlogSize: 100}},
				dataNodeMetrics:  map[int64]*metricsinfo.DataNodeQuotaMetrics{2: {Effect: metricsinfo.NodeEffect{NodeID: 2}}},
				dataCoordMetrics: &metricsinfo.DataCoordQuotaMetrics{TotalBinlogSize: 200},
			}
			proxies.EXPECT().GetProxyMetrics(mock.Anything).Run(func(ctx context.Context) {
				require.True(t, quotaCenter.lock.TryLock(), "Proxy metrics RPC must run outside the quota lock")
				quotaCenter.lock.Unlock()
				_, hasDeadline := ctx.Deadline()
				require.True(t, hasDeadline)
			}).Return(tc.responses, tc.fetchErr).Once()

			core := &Core{quotaCenter: quotaCenter}
			response, err := core.GetQuotaMetrics(context.Background(), &internalpb.GetQuotaMetricsRequest{})
			require.NoError(t, err)
			require.NoError(t, merr.Error(response.GetStatus()))
			var got metricsinfo.QuotaCenterMetrics
			require.NoError(t, metricsinfo.UnmarshalComponentInfos(response.GetMetricsInfo(), &got))
			assert.Equal(t, quotaCenter.queryNodeMetrics, got.QueryNodeMetrics)
			assert.Equal(t, quotaCenter.dataNodeMetrics, got.DataNodeMetrics)
			assert.Equal(t, quotaCenter.dataCoordMetrics, got.DataCoordMetrics)
			assert.Equal(t, tc.wantProxies, got.ProxyMetrics)
		})
	}
}

func TestTORequestLimiter(t *testing.T) {
	ctx := context.Background()
	qc := mocks.NewMixCoord(t)
	meta := mockrootcoord.NewIMetaTable(t)
	pcm := proxyutil.NewMockProxyClientManager(t)
	core, _ := NewCore(ctx)
	core.tsoAllocator = newMockTsoAllocator()

	quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
	pcm.EXPECT().GetProxyCount().Return(2)
	limitNode := rlinternal.NewRateLimiterNode(internalpb.RateScope_Cluster)
	a := ratelimitutil.NewLimiter(500, 500)
	a.SetLimit(200)
	b := ratelimitutil.NewLimiter(100, 100)
	limitNode.GetLimiters().Insert(internalpb.RateType_DMLInsert, a)
	limitNode.GetLimiters().Insert(internalpb.RateType_DMLDelete, b)
	limitNode.GetLimiters().Insert(internalpb.RateType_DMLBulkLoad, GetInfLimiter(internalpb.RateType_DMLBulkLoad))
	limitNode.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToRead, &rlinternal.QuotaStateInfo{ErrorCode: commonpb.ErrorCode_ForceDeny})

	quotaCenter.rateAllocateStrategy = Average
	proxyLimit := quotaCenter.toRequestLimiter(limitNode)
	assert.Equal(t, 1, len(proxyLimit.Rates))
	assert.Equal(t, internalpb.RateType_DMLInsert, proxyLimit.Rates[0].Rt)
	assert.Equal(t, float64(100), proxyLimit.Rates[0].R)
	assert.Equal(t, 1, len(proxyLimit.States))
	assert.Equal(t, milvuspb.QuotaState_DenyToRead, proxyLimit.States[0])
	assert.Equal(t, 1, len(proxyLimit.Codes))
	assert.Equal(t, commonpb.ErrorCode_ForceDeny, proxyLimit.Codes[0])
}

func TestDatabaseForceDenyDDL(t *testing.T) {
	getQuotaCenter := func() (*QuotaCenter, *mockrootcoord.IMetaTable) {
		ctx := context.Background()
		qc := mocks.NewMixCoord(t)
		meta := mockrootcoord.NewIMetaTable(t)
		pcm := proxyutil.NewMockProxyClientManager(t)
		core, _ := NewCore(ctx)
		core.tsoAllocator = newMockTsoAllocator()

		quotaCenter := NewQuotaCenter(pcm, qc, core.tsoAllocator, meta)
		return quotaCenter, meta
	}

	t.Run("fail to list database", func(t *testing.T) {
		quotaCenter, meta := getQuotaCenter()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, errors.New("mock error")).Once()
		quotaCenter.calculateDBDDLRates()
	})

	t.Run("force deny ddl for database", func(t *testing.T) {
		quotaCenter, meta := getQuotaCenter()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				ID: 1, Name: "db1", Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseForceDenyDDLKey,
						Value: "true",
					},
				},
			},
			{
				ID: 2, Name: "db2", Properties: []*commonpb.KeyValuePair{
					{
						Key:   "aaa",
						Value: "true",
					},
				},
			},
			{
				ID: 3, Name: "db3", Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseForceDenyDDLKey,
						Value: "100",
					},
				},
			},
		}, nil).Once()
		quotaCenter.calculateDBDDLRates()

		limiters := quotaCenter.rateLimiter.GetDatabaseLimiters(1)
		assert.Equal(t, 1, limiters.GetQuotaStates().Len())
		assert.True(t, limiters.GetQuotaStates().Contain(milvuspb.QuotaState_DenyToDDL))

		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLCollection)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLPartition)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLIndex)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLCompaction)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLFlush)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
	})

	t.Run("force deny detail ddl for database", func(t *testing.T) {
		quotaCenter, meta := getQuotaCenter()
		meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
			{
				ID: 1, Name: "foo123", Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseForceDenyCollectionDDLKey,
						Value: "true",
					},
					{
						Key:   common.DatabaseForceDenyPartitionDDLKey,
						Value: "true",
					},
					{
						Key:   common.DatabaseForceDenyFlushDDLKey,
						Value: "true",
					},
					{
						Key:   common.DatabaseForceDenyCompactionDDLKey,
						Value: "true",
					},
					{
						Key:   common.DatabaseForceDenyIndexDDLKey,
						Value: "true",
					},
				},
			},
		}, nil).Once()
		quotaCenter.calculateDBDDLRates()

		limiters := quotaCenter.rateLimiter.GetDatabaseLimiters(1)
		assert.Equal(t, 1, limiters.GetQuotaStates().Len())
		assert.True(t, limiters.GetQuotaStates().Contain(milvuspb.QuotaState_DenyToDDL))

		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLCollection)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLPartition)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLIndex)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLCompaction)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
		{
			limiter, ok := limiters.GetLimiters().Get(internalpb.RateType_DDLFlush)
			assert.Equal(t, true, ok)
			assert.EqualValues(t, 0.0, limiter.Limit())
		}
	})
}

func TestQuotaCenterWatchQuotaAndLimitInitializesDiskQuotaScopes(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	nodeID := paramtable.GetStringNodeID()

	for key, value := range map[string]string{
		pt.QuotaConfig.DiskProtectionEnabled.Key:  "true",
		pt.QuotaConfig.DiskQuota.Key:              "2048",
		pt.QuotaConfig.DiskQuotaPerDB.Key:         "1024",
		pt.QuotaConfig.DiskQuotaPerCollection.Key: "512",
		pt.QuotaConfig.DiskQuotaPerPartition.Key:  "256",
	} {
		require.NoError(t, pt.Save(key, value))
		defer pt.Reset(key)
	}

	scopes := []string{"cluster", "db", "collection", "partition"}
	for _, scope := range scopes {
		metrics.DiskQuota.DeleteLabelValues(nodeID, scope)
	}

	meta := mockrootcoord.NewIMetaTable(t)
	quotaCenter := NewQuotaCenter(proxyutil.NewMockProxyClientManager(t), mocks.NewMixCoord(t), newMockTsoAllocator(), meta)
	quotaCenter.watchQuotaAndLimit()

	want := map[string]float64{
		"cluster":    pt.QuotaConfig.DiskQuota.GetAsFloat(),
		"db":         pt.QuotaConfig.DiskQuotaPerDB.GetAsFloat(),
		"collection": pt.QuotaConfig.DiskQuotaPerCollection.GetAsFloat(),
		"partition":  pt.QuotaConfig.DiskQuotaPerPartition.GetAsFloat(),
	}
	// A gauge that was never set reads 0, so require a non-zero partition quota.
	require.NotZero(t, want["partition"])
	for _, scope := range scopes {
		assert.Equal(t, want[scope], testutil.ToFloat64(metrics.DiskQuota.WithLabelValues(nodeID, scope)), scope)
	}
}

func TestQuotaCenterWatchQueryNodeMemoryAvgHighWaterLevel(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	lowKey := params.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.Key
	highKey := params.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.Key
	defer params.Reset(lowKey)
	defer params.Reset(highKey)

	quotaCenter := &QuotaCenter{}
	quotaCenter.watchQuotaAndLimit()
	assert.Equal(t, 0.95, testutil.ToFloat64(metrics.QueryNodeMemoryAvgHighWaterLevel))

	steps := []struct {
		name     string
		key      string
		value    string
		expected float64
	}{
		// 0.75 is below the default avg low (0.85), so it falls back to 0.95.
		{"high below default low", highKey, "0.75", 0.95},
		{"low lowered", lowKey, "0.7", 0.75},
		{"high raised", highKey, "0.8", 0.8},
	}
	for _, step := range steps {
		params.Save(step.key, step.value)
		assert.Equal(t, step.expected, testutil.ToFloat64(metrics.QueryNodeMemoryAvgHighWaterLevel), step.name)
	}
}
