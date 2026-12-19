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
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQuotaCollectionMetricRefresh(t *testing.T) {
	t.Run("per collection", testQuotaCollectionMetricRefresh)
	t.Run("aggregate", func(t *testing.T) {
		setAggregateEntityMetricsModeForTest(t)
		testQuotaCollectionMetricRefresh(t)
	})
}

func testQuotaCollectionMetricRefresh(t *testing.T) {
	paramtable.Init()
	metrics.RootCoordNumEntities.Reset()
	metrics.RootCoordIndexedNumEntities.Reset()
	t.Cleanup(metrics.RootCoordNumEntities.Reset)
	t.Cleanup(metrics.RootCoordIndexedNumEntities.Reset)
	coll := &model.Collection{DBName: "db", Name: "old", Fields: []*model.Field{{FieldID: 2}}}
	node := metricsinfo.QueryNodeInfos{CollectionMetrics: &metricsinfo.QueryNodeCollectionMetrics{CollectionRows: map[int64]int64{1: 9}}}
	query := &metricsinfo.QueryCoordTopology{Cluster: metricsinfo.QueryClusterTopology{ConnectedNodes: []metricsinfo.QueryNodeInfos{node}}}
	info := &metricsinfo.DataCoordCollectionInfo{NumEntitiesTotal: 12, IndexInfo: []*metricsinfo.DataCoordIndexInfo{{IndexName: "idx", FieldID: 2, NumEntitiesIndexed: 10}}}
	cm := &metricsinfo.DataCoordCollectionMetrics{Collections: map[int64]*metricsinfo.DataCoordCollectionInfo{1: info}}
	data := &metricsinfo.DataCoordTopology{}
	data.Cluster.Self.QuotaMetrics = &metricsinfo.DataCoordQuotaMetrics{}
	data.Cluster.Self.CollectionMetrics = cm
	coord := mocks.NewMixCoord(t)
	var queryErr error
	coord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, *milvuspb.GetMetricsRequest) (*metricsinfo.QueryCoordTopology, error) {
		return query, queryErr
	})
	coord.EXPECT().GetDataCoordTopology(mock.Anything, mock.Anything).Return(data, nil)
	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(nil, nil)
	meta.EXPECT().GetCollectionByIDWithMaxTs(mock.Anything, int64(1)).Return(coll, nil)
	proxies := proxyutil.NewMockProxyClientManager(t)

	q := NewQuotaCenter(proxies, coord, nil, meta)
	t.Cleanup(q.cancel)
	require.NoError(t, q.collectMetrics())
	require.Equal(t, 2, testutil.CollectAndCount(metrics.RootCoordNumEntities))
	require.Equal(t, 1, testutil.CollectAndCount(metrics.RootCoordIndexedNumEntities))
	// A failed QueryNode keeps the old loaded label while DataCoord publishes the rename.
	coll.Name = "new"
	query.Cluster.ConnectedNodes = append(query.Cluster.ConnectedNodes, metricsinfo.QueryNodeInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{HasError: true},
	})
	info.NumEntitiesTotal = 15
	info.IndexInfo[0].NumEntitiesIndexed = 13
	require.NoError(t, q.collectMetrics())
	require.Equal(t, 2, testutil.CollectAndCount(metrics.RootCoordNumEntities))
	require.Equal(t, 9.0, testutil.ToFloat64(metrics.RootCoordNumEntities.WithLabelValues("db", "old", metrics.LoadedLabel)))
	require.Equal(t, 15.0, testutil.ToFloat64(metrics.RootCoordNumEntities.WithLabelValues("db", "new", metrics.TotalLabel)))
	require.Equal(t, 1, testutil.CollectAndCount(metrics.RootCoordIndexedNumEntities))
	require.Equal(t, 13.0, testutil.ToFloat64(metrics.RootCoordIndexedNumEntities.WithLabelValues("db", "new", "idx", "false")))

	// A failed topology RPC still lets DataCoord remove a dropped index.
	queryErr = context.DeadlineExceeded
	info.IndexInfo = nil
	require.ErrorIs(t, q.collectMetrics(), queryErr)
	require.Zero(t, testutil.CollectAndCount(metrics.RootCoordIndexedNumEntities))

	// A complete, empty query snapshot removes loaded labels even when DataCoord is unavailable.
	queryErr = nil
	query.Cluster.ConnectedNodes = nil
	data.Cluster.Self.CollectionMetrics = nil
	require.NoError(t, q.collectMetrics())
	require.Equal(t, 1, testutil.CollectAndCount(metrics.RootCoordNumEntities))
	require.Equal(t, 15.0, testutil.ToFloat64(metrics.RootCoordNumEntities.WithLabelValues("db", "new", metrics.TotalLabel)))
	data.Cluster.Self.CollectionMetrics = cm
	delete(cm.Collections, 1)
	require.NoError(t, q.collectMetrics())
	require.Zero(t, testutil.CollectAndCount(metrics.RootCoordNumEntities))
}

func TestQuotaRateLimitRatiosOnPartialRefresh(t *testing.T) {
	paramtable.Init()
	metrics.RootCoordRateLimitRatio.Reset()
	t.Cleanup(metrics.RootCoordRateLimitRatio.Reset)
	q := NewQuotaCenter(nil, nil, nil, nil)
	t.Cleanup(q.cancel)
	q.publishRateLimitRatios(map[int64]float64{1: 0.5, 2: 0.25}, true)
	q.publishRateLimitRatios(map[int64]float64{2: 0.5, 3: 0.25}, false)
	require.Equal(t, 3, testutil.CollectAndCount(metrics.RootCoordRateLimitRatio))
	require.Equal(t, 0.5, testutil.ToFloat64(metrics.RootCoordRateLimitRatio.WithLabelValues("1")))
	require.Equal(t, 0.5, testutil.ToFloat64(metrics.RootCoordRateLimitRatio.WithLabelValues("2")))
	require.Equal(t, 0.75, testutil.ToFloat64(metrics.RootCoordRateLimitRatio.WithLabelValues("3")))
	q.publishRateLimitRatios(map[int64]float64{2: 0.1}, true)
	require.Equal(t, 1, testutil.CollectAndCount(metrics.RootCoordRateLimitRatio))
	require.InDelta(t, 0.9, testutil.ToFloat64(metrics.RootCoordRateLimitRatio.WithLabelValues("2")), 0.0001)
	q.incompleteQuotaMetrics = true
	key := Params.QuotaConfig.ForceDenyWriting.Key
	old := Params.QuotaConfig.ForceDenyWriting.GetValue()
	Params.Save(key, "true")
	t.Cleanup(func() { Params.Save(key, old) })
	require.NoError(t, q.calculateWriteRates())
	require.Zero(t, testutil.CollectAndCount(metrics.RootCoordRateLimitRatio))
}

func TestQuotaLocalCollectionMetricRefresh(t *testing.T) {
	setQuotaTestParam(t, &Params.QuotaConfig.CollectionStatsCacheEnabled, "true")
	setQuotaTestParam(t, &Params.QuotaConfig.LocalQuotaCalculationEnabled, "true")
	metrics.RootCoordNumEntities.Reset()
	t.Cleanup(metrics.RootCoordNumEntities.Reset)

	meta := quotaMetaForTest(1)
	meta.collID2Meta[100].DBName = "db"
	meta.collID2Meta[100].Name = "local"
	mix := mocks.NewMixCoord(t)
	query := &metricsinfo.QueryCoordTopology{}
	mix.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).Return(query, nil)
	mix.EXPECT().GetConnectedDataNodeMetrics(mock.Anything, mock.Anything).Return(nil, nil)
	source := &localQuotaTestSource{
		MixCoord: mix,
		values:   make(map[int64]*metricsinfo.CollectionQuotaSnapshot),
		changes:  make(map[int64]*metricsinfo.CollectionQuotaSnapshot),
	}
	source.put(100, 10)
	q := NewQuotaCenter(proxyutil.NewProxyClientManager(nil), source, nil, meta)
	t.Cleanup(q.cancel)

	// Row statistics exist even when no DataNode reports the collection for quota.
	require.NoError(t, q.collectMetrics())
	require.Equal(t, 12.0, testutil.ToFloat64(metrics.RootCoordNumEntities.WithLabelValues("db", "local", metrics.TotalLabel)))

	// Local row removals are authoritative even if QueryCoord fails.
	source.changes[100] = &metricsinfo.CollectionQuotaSnapshot{}
	query.Cluster.Self.HasError = true
	require.NoError(t, q.collectMetrics())
	require.Zero(t, testutil.CollectAndCount(metrics.RootCoordNumEntities))
}
