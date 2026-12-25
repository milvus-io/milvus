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
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	"go.uber.org/multierr"
	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/tso"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/internal/util/quota"
	"github.com/milvus-io/milvus/internal/util/quotasync"
	rlinternal "github.com/milvus-io/milvus/internal/util/ratelimitutil"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	GetMetricsTimeout = 10 * time.Second
	SetRatesTimeout   = 10 * time.Second
)

type RateAllocateStrategy int32

const (
	Average      RateAllocateStrategy = 0
	ByRateWeight RateAllocateStrategy = 1
)

var DefaultRateAllocateStrategy = Average

const Inf = ratelimitutil.Inf

type Limit = ratelimitutil.Limit

func GetInfLimiter(_ internalpb.RateType) *ratelimitutil.Limiter {
	// It indicates an infinite limiter with burst is 0
	return ratelimitutil.NewLimiter(Inf, 0)
}

func GetEarliestLimiter() *ratelimitutil.Limiter {
	// It indicates an earliest limiter with burst is 0
	return ratelimitutil.NewLimiter(0, 0)
}

type opType int

const (
	ddl opType = iota
	dml
	dql
	allOps
)

var ddlRateTypes = typeutil.NewSet(
	internalpb.RateType_DDLCollection,
	internalpb.RateType_DDLPartition,
	internalpb.RateType_DDLIndex,
	internalpb.RateType_DDLFlush,
	internalpb.RateType_DDLCompaction,
)

var dmlRateTypes = typeutil.NewSet(
	internalpb.RateType_DMLInsert,
	internalpb.RateType_DMLDelete,
	internalpb.RateType_DMLBulkLoad,
)

var dqlRateTypes = typeutil.NewSet(
	internalpb.RateType_DQLSearch,
	internalpb.RateType_DQLQuery,
)

type LimiterRange struct {
	RateScope        internalpb.RateScope
	OpType           opType
	IncludeRateTypes typeutil.Set[internalpb.RateType]
	ExcludeRateTypes typeutil.Set[internalpb.RateType]
}

// QuotaCenter manages the quota and limitations of the whole cluster,
// it receives metrics info from DataNodes, QueryNodes and Proxies, and
// notifies Proxies to limit rate of requests from clients or reject
// all requests when the cluster met resources issues.
// Limitations:
//  1. DML throughput limitation;
//  2. DDL, DQL qps/rps limitation;
//
// Protections:
//  1. TT protection -> 				dqlRate = maxDQLRate * (maxDelay - ttDelay) / maxDelay
//  2. Memory protection -> 			dmlRate = maxDMLRate * (highMem - curMem) / (highMem - lowMem)
//  3. Disk quota protection ->			force deny writing if exceeded
//  4. DQL Queue length protection ->   dqlRate = curDQLRate * CoolOffSpeed
//  5. DQL queue latency protection ->  dqlRate = curDQLRate * CoolOffSpeed
//  6. Search result protection ->	 	searchRate = curSearchRate * CoolOffSpeed
//  7. GrowingSegsSize protection ->    dmlRate = maxDMLRate * (high - cur) / (high - low)
//
// If necessary, user can also manually force to deny RW requests.
type QuotaCenter struct {
	publishedRules quotasync.Publisher
	versionedRates bool
	localQuota     *localQuotaState
	ctx            context.Context
	cancel         context.CancelFunc

	// clients
	proxies  proxyutil.ProxyClientManagerInterface
	mixCoord types.MixCoord
	meta     IMetaTable

	lock sync.RWMutex

	// metrics
	queryNodeMetrics map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics
	dataNodeMetrics  map[UniqueID]*metricsinfo.DataNodeQuotaMetrics
	dataCoordMetrics *metricsinfo.DataCoordQuotaMetrics
	diskMu           sync.Mutex // guards dataCoordMetrics and totalBinlogSize
	totalBinlogSize  int64

	readableCollections map[int64]map[int64][]int64            // db id -> collection id -> partition id
	writableCollections map[int64]map[int64][]int64            // db id -> collection id -> partition id
	dbs                 *typeutil.ConcurrentMap[string, int64] // db name -> db id
	collections         *typeutil.ConcurrentMap[string, int64] // db id + collection name -> collection id

	// this is a transitional data structure to cache db id for each collection.
	// TODO many metrics information only have collection id currently, it can be removed after db id add into all metrics.
	collectionIDToDBID *typeutil.ConcurrentMap[int64, int64] // collection id ->  db id

	collectionProps map[int64]map[string]string // collection id -> collection properties

	// Entity series exported in the last round, used to remove stale ones. Nil in
	// aggregate mode, which exports no per-collection series.
	publishedTotals  map[collectionMetricLabels]struct{}
	publishedIndexes map[indexedEntitiesKey]struct{}

	rateLimiter *rlinternal.RateLimiterTree

	tsoAllocator tso.Allocator

	rateAllocateStrategy RateAllocateStrategy

	// Write factors applied in the last round, by collection ID. calculateWriteRates reuses a collection's
	// previous factor while the new one differs by less than FactorChangeThreshold, so small changes don't move proxy rates.
	prevFactors map[int64]float64

	keyManager *KeyManager

	stopOnce sync.Once
	stopChan chan struct{}
	wg       sync.WaitGroup
}

// NewQuotaCenter returns a new QuotaCenter.
func NewQuotaCenter(proxies proxyutil.ProxyClientManagerInterface, mixCoord types.MixCoord, tsoAllocator tso.Allocator, meta IMetaTable,
) *QuotaCenter {
	ctx, cancel := context.WithCancel(context.TODO()) //nolint:gosec // cancel is stored and called in stop()

	q := &QuotaCenter{
		ctx:                  ctx,
		versionedRates:       Params.QuotaConfig.VersionedRatesEnabled.GetAsBool(),
		cancel:               cancel,
		proxies:              proxies,
		lock:                 sync.RWMutex{},
		mixCoord:             mixCoord,
		tsoAllocator:         tsoAllocator,
		meta:                 meta,
		readableCollections:  make(map[int64]map[int64][]int64, 0),
		writableCollections:  make(map[int64]map[int64][]int64, 0),
		collectionProps:      make(map[int64]map[string]string),
		rateLimiter:          rlinternal.NewRateLimiterTree(initInfLimiter(internalpb.RateScope_Cluster, allOps)),
		rateAllocateStrategy: DefaultRateAllocateStrategy,
		prevFactors:          make(map[int64]float64),
		stopChan:             make(chan struct{}),
	}
	q.clearMetrics()
	return q
}

func initInfLimiter(rateScope internalpb.RateScope, opType opType) *rlinternal.RateLimiterNode {
	return initLimiter(GetInfLimiter, rateScope, opType)
}

func newParamLimiterFunc(rateScope internalpb.RateScope, opType opType) func() *rlinternal.RateLimiterNode {
	return func() *rlinternal.RateLimiterNode {
		return initLimiter(func(rt internalpb.RateType) *ratelimitutil.Limiter {
			limitVal := quota.GetQuotaValue(rateScope, rt, Params)
			return ratelimitutil.NewLimiter(Limit(limitVal), 0)
		}, rateScope, opType)
	}
}

func newParamLimiterFuncWithLimitFunc(rateScope internalpb.RateScope,
	opType opType,
	limitFunc func(internalpb.RateType) Limit,
) func() *rlinternal.RateLimiterNode {
	return func() *rlinternal.RateLimiterNode {
		return initLimiter(func(rt internalpb.RateType) *ratelimitutil.Limiter {
			limitVal := limitFunc(rt)
			return ratelimitutil.NewLimiter(limitVal, 0)
		}, rateScope, opType)
	}
}

func initLimiter(limiterFunc func(internalpb.RateType) *ratelimitutil.Limiter, rateScope internalpb.RateScope, opType opType) *rlinternal.RateLimiterNode {
	rateLimiters := rlinternal.NewRateLimiterNode(rateScope)
	getRateTypes(rateScope, opType).Range(func(rt internalpb.RateType) bool {
		rateLimiters.GetLimiters().GetOrInsert(rt, limiterFunc(rt))
		return true
	})
	return rateLimiters
}

func updateLimiter(node *rlinternal.RateLimiterNode, limiter *ratelimitutil.Limiter, limiterRange *LimiterRange) {
	if node == nil {
		mlog.Warn(context.TODO(), "update limiter failed, node is nil", mlog.Any("rateScope", limiterRange.RateScope), mlog.Any("opType", limiterRange.OpType))
		return
	}
	limiters := node.GetLimiters()
	rateTypes := getRateTypes(limiterRange.RateScope, limiterRange.OpType)
	if limiterRange.IncludeRateTypes.Len() > 0 {
		rateTypes = rateTypes.Intersection(limiterRange.IncludeRateTypes)
	}
	if limiterRange.ExcludeRateTypes.Len() > 0 {
		rateTypes = rateTypes.Complement(limiterRange.ExcludeRateTypes)
	}
	rateTypes.Range(func(rt internalpb.RateType) bool {
		originLimiter, ok := limiters.Get(rt)
		if !ok {
			mlog.Warn(context.TODO(), "update limiter failed, limiter not found",
				mlog.Any("rateScope", limiterRange.RateScope),
				mlog.Any("opType", limiterRange.OpType),
				mlog.Any("rateType", rt))
			return true
		}
		originLimiter.SetLimit(limiter.Limit())
		return true
	})
}

func getRateTypes(scope internalpb.RateScope, opType opType) typeutil.Set[internalpb.RateType] {
	var allRateTypes typeutil.Set[internalpb.RateType]
	switch scope {
	case internalpb.RateScope_Cluster:
		allRateTypes = ddlRateTypes.Union(dmlRateTypes).Union(dqlRateTypes)
		allRateTypes.Insert(internalpb.RateType_DDLDB)
	case internalpb.RateScope_Database:
		allRateTypes = ddlRateTypes.Union(dmlRateTypes).Union(dqlRateTypes)
	case internalpb.RateScope_Collection:
		allRateTypes = typeutil.NewSet(internalpb.RateType_DDLFlush).Union(dmlRateTypes).Union(dqlRateTypes)
	case internalpb.RateScope_Partition:
		allRateTypes = dmlRateTypes.Union(dqlRateTypes)
	default:
		panic("Unknown rate scope:" + scope.String())
	}

	switch opType {
	case ddl:
		return ddlRateTypes.Intersection(allRateTypes)
	case dml:
		return dmlRateTypes.Intersection(allRateTypes)
	case dql:
		return dqlRateTypes.Intersection(allRateTypes)
	default:
		return allRateTypes
	}
}

func (q *QuotaCenter) Start() {
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		q.run()
	}()
}

func (q *QuotaCenter) SetKeyManager(km *KeyManager) {
	q.keyManager = km
}

func (q *QuotaCenter) watchQuotaAndLimit() {
	pt := paramtable.Get()
	metrics.QueryNodeMemoryHighWaterLevel.Set(pt.QuotaConfig.QueryNodeMemoryHighWaterLevel.GetAsFloat())
	metrics.QueryNodeMemoryAvgHighWaterLevel.Set(pt.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.GetAsFloat())
	metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "cluster").Set(pt.QuotaConfig.DiskQuota.GetAsFloat())
	metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "db").Set(pt.QuotaConfig.DiskQuotaPerDB.GetAsFloat())
	metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "collection").Set(pt.QuotaConfig.DiskQuotaPerCollection.GetAsFloat())
	metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "partition").Set(pt.QuotaConfig.DiskQuotaPerPartition.GetAsFloat())
	pt.Watch(pt.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, config.NewHandler(pt.QuotaConfig.QueryNodeMemoryHighWaterLevel.Key, func(event *config.Event) {
		metrics.QueryNodeMemoryHighWaterLevel.Set(pt.QuotaConfig.QueryNodeMemoryHighWaterLevel.GetAsFloat())
	}))
	// The avg high water level falls back to its default when it is below
	// the avg low water level, so refresh it on changes of either key.
	for _, key := range []string{pt.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.Key, pt.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.Key} {
		pt.Watch(key, config.NewHandler(key, func(event *config.Event) {
			metrics.QueryNodeMemoryAvgHighWaterLevel.Set(pt.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.GetAsFloat())
		}))
	}
	pt.Watch(pt.QuotaConfig.DiskQuota.Key, config.NewHandler(pt.QuotaConfig.DiskQuota.Key, func(event *config.Event) {
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "cluster").Set(pt.QuotaConfig.DiskQuota.GetAsFloat())
		// cause db/collection/partition quota will use cluster quota as default, so we need to update them when cluster quota is updated
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "db").Set(pt.QuotaConfig.DiskQuotaPerDB.GetAsFloat())
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "collection").Set(pt.QuotaConfig.DiskQuotaPerCollection.GetAsFloat())
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "partition").Set(pt.QuotaConfig.DiskQuotaPerPartition.GetAsFloat())
	}))
	pt.Watch(pt.QuotaConfig.DiskQuotaPerDB.Key, config.NewHandler(pt.QuotaConfig.DiskQuotaPerDB.Key, func(event *config.Event) {
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "db").Set(pt.QuotaConfig.DiskQuotaPerDB.GetAsFloat())
	}))
	pt.Watch(pt.QuotaConfig.DiskQuotaPerCollection.Key, config.NewHandler(pt.QuotaConfig.DiskQuotaPerCollection.Key, func(event *config.Event) {
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "collection").Set(pt.QuotaConfig.DiskQuotaPerCollection.GetAsFloat())
	}))
	pt.Watch(pt.QuotaConfig.DiskQuotaPerPartition.Key, config.NewHandler(pt.QuotaConfig.DiskQuotaPerPartition.Key, func(event *config.Event) {
		metrics.DiskQuota.WithLabelValues(paramtable.GetStringNodeID(), "partition").Set(pt.QuotaConfig.DiskQuotaPerPartition.GetAsFloat())
	}))
}

// run starts the service of QuotaCenter.
func (q *QuotaCenter) run() {
	interval := Params.QuotaConfig.QuotaCenterCollectInterval.GetAsDuration(time.Second)
	mlog.Info(q.ctx, "Start QuotaCenter", mlog.Duration("collectInterval", interval))
	q.watchQuotaAndLimit()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-q.stopChan:
			mlog.Info(q.ctx, "QuotaCenter exit")
			return
		case <-ticker.C:
			err := q.collectMetrics()
			if err != nil {
				mlog.Warn(q.ctx, "quotaCenter collect metrics failed", mlog.Err(err))
				q.retryPublishedRates()
				break
			}
			err = q.calculateRates()
			if err != nil {
				mlog.Warn(q.ctx, "quotaCenter calculate rates failed", mlog.Err(err))
				q.retryPublishedRates()
				break
			}
			err = q.sendRatesToProxy()
			if err != nil {
				mlog.Warn(q.ctx, "quotaCenter send rates to proxy failed", mlog.Err(err))
			}
			q.recordMetrics()
		}
	}
}

// stop would stop the service of QuotaCenter.
func (q *QuotaCenter) stop() {
	mlog.Info(q.ctx, "stop quota center")
	q.stopOnce.Do(func() {
		// cancel all blocking request to coord
		q.cancel()
		close(q.stopChan)
	})
	q.wg.Wait()
}

// clearMetrics removes all metrics stored in QuotaCenter.
func (q *QuotaCenter) clearMetrics() {
	q.dataNodeMetrics = make(map[UniqueID]*metricsinfo.DataNodeQuotaMetrics, 0)
	q.queryNodeMetrics = make(map[UniqueID]*metricsinfo.QueryNodeQuotaMetrics, 0)
	q.dbs = typeutil.NewConcurrentMap[string, int64]()
	if q.localQuota == nil {
		q.collectionIDToDBID = typeutil.NewConcurrentMap[int64, int64]()
		q.collections = typeutil.NewConcurrentMap[string, int64]()
		q.collectionProps = make(map[int64]map[string]string)
	}
}

func updateNumEntitiesLoaded(current map[int64]int64, qn *metricsinfo.QueryNodeCollectionMetrics) map[int64]int64 {
	for collectionID, rowNum := range qn.CollectionRows {
		current[collectionID] += rowNum
	}
	return current
}

func FormatCollectionKey(dbID int64, collectionName string) string {
	return fmt.Sprintf("%d.%s", dbID, collectionName)
}

func SplitCollectionKey(key string) (dbID int64, collectionName string) {
	splits := strings.Split(key, ".")
	if len(splits) == 2 {
		dbID, _ = strconv.ParseInt(splits[0], 10, 64)
		collectionName = splits[1]
	}
	return dbID, collectionName
}

// indexedEntitiesKey identifies the indexed entity series of one index. In
// aggregate mode collectionName is metrics.AllLabel.
type indexedEntitiesKey struct {
	dbName         string
	collectionName string
	indexName      string
	isVectorIndex  string
}

// collectionMetricLabels identifies the series of one collection.
type collectionMetricLabels struct {
	dbName         string
	collectionName string
}

// publishEntities reports the total and indexed entities counted by DataCoord.
// rows must hold all collections known to DataCoord. In aggregate mode it only
// adds them to totalByDB and indexedByKey, which publishAggregateEntityMetrics
// exports later.
//
// It owns the per-collection series: one that is not reported again, because the
// collection or index was dropped, the collection was renamed or has no segments
// left, is removed. Series are compared by label, so a collection recreated under
// the same name keeps its series.
func (q *QuotaCenter) publishEntities(ctx context.Context, rows map[int64]int64, indexInfo map[int64][]*metricsinfo.DataCoordIndexInfo,
	aggregate bool, totalByDB map[string]int64, indexedByKey map[indexedEntitiesKey]int64,
) {
	var totals map[collectionMetricLabels]struct{}
	var indexes map[indexedEntitiesKey]struct{}
	if !aggregate {
		totals = make(map[collectionMetricLabels]struct{}, len(rows))
		indexes = make(map[indexedEntitiesKey]struct{}, len(indexInfo))
	}
	for collectionID, numEntities := range rows {
		coll, err := q.quotaCollection(ctx, collectionID)
		if err != nil {
			// The collection has been removed from rootcoord meta.
			continue
		}
		collectionName := coll.Name
		if aggregate {
			collectionName = metrics.AllLabel
			totalByDB[coll.DBName] += numEntities
		} else {
			metrics.RootCoordNumEntities.WithLabelValues(coll.DBName, collectionName, metrics.TotalLabel).Set(float64(numEntities))
			totals[collectionMetricLabels{dbName: coll.DBName, collectionName: collectionName}] = struct{}{}
		}
		for _, info := range indexInfo[collectionID] {
			key := indexedEntitiesKey{
				dbName:         coll.DBName,
				collectionName: collectionName,
				indexName:      info.IndexName,
				isVectorIndex:  strconv.FormatBool(info.IsVectorIndex),
			}
			if aggregate {
				indexedByKey[key] += info.NumEntitiesIndexed
				continue
			}
			metrics.RootCoordIndexedNumEntities.WithLabelValues(
				key.dbName, key.collectionName, key.indexName, key.isVectorIndex).Set(float64(info.NumEntitiesIndexed))
			indexes[key] = struct{}{}
		}
	}
	for labels := range q.publishedTotals {
		if _, ok := totals[labels]; !ok {
			metrics.RootCoordNumEntities.DeleteLabelValues(labels.dbName, labels.collectionName, metrics.TotalLabel)
		}
	}
	for key := range q.publishedIndexes {
		if _, ok := indexes[key]; !ok {
			metrics.RootCoordIndexedNumEntities.DeleteLabelValues(key.dbName, key.collectionName, key.indexName, key.isVectorIndex)
		}
	}
	q.publishedTotals, q.publishedIndexes = totals, indexes
}

// publishAggregateEntityMetrics replaces the aggregate entity gauges with the
// values of one complete refresh.
func publishAggregateEntityMetrics(loadedByDB, totalByDB map[string]int64, indexedByKey map[indexedEntitiesKey]int64) {
	metrics.RootCoordNumEntities.Reset()
	metrics.RootCoordIndexedNumEntities.Reset()
	for dbName, numEntity := range loadedByDB {
		metrics.RootCoordNumEntities.WithLabelValues(dbName, metrics.AllLabel, metrics.LoadedLabel).Set(float64(numEntity))
	}
	for dbName, numEntity := range totalByDB {
		metrics.RootCoordNumEntities.WithLabelValues(dbName, metrics.AllLabel, metrics.TotalLabel).Set(float64(numEntity))
	}
	for key, numEntity := range indexedByKey {
		metrics.RootCoordIndexedNumEntities.WithLabelValues(
			key.dbName,
			key.collectionName,
			key.indexName,
			key.isVectorIndex,
		).Set(float64(numEntity))
	}
}

// loadedCollectionIDs returns the collections that are loaded on at least one
// QueryNode or StreamingNode, according to the last collected node metrics.
func (q *QuotaCenter) loadedCollectionIDs() typeutil.UniqueSet {
	collections := typeutil.NewUniqueSet()
	for _, metric := range q.queryNodeMetrics {
		collections.Insert(metric.Effect.CollectionIDs...)
	}
	return collections
}

// collectMetrics sends GetMetrics requests to DataCoord and QueryCoord to sync the metrics in DataNodes and QueryNodes.
func (q *QuotaCenter) collectMetrics() error {
	q.lock.Lock()
	defer q.lock.Unlock()

	q.prepareLocalQuota()
	oldDataNodes := typeutil.NewSet(lo.Keys(q.dataNodeMetrics)...)
	oldQueryNodes := typeutil.NewSet(lo.Keys(q.queryNodeMetrics)...)
	q.clearMetrics()

	ctx, cancel := context.WithTimeout(q.ctx, GetMetricsTimeout)
	defer cancel()

	group := &errgroup.Group{}

	// In aggregate mode the entity gauges are built per database here and
	// published only after every source answered, so a slow or failed refresh
	// keeps the last complete values instead of exposing partial ones.
	aggregateCollectionMetrics := metrics.IsCollectionLevelMetricsAggregateMode()
	numEntitiesLoadedByDB := make(map[string]int64)
	numEntitiesTotalByDB := make(map[string]int64)
	indexedEntitiesByKey := make(map[indexedEntitiesKey]int64)

	// get Query cluster metrics
	group.Go(func() error {
		queryCoordTopology, err := getQueryCoordMetrics(ctx, q.mixCoord)
		if err != nil {
			return err
		}

		numEntitiesLoaded := make(map[int64]int64)
		for _, queryNodeMetric := range queryCoordTopology.Cluster.ConnectedNodes {
			if queryNodeMetric.QuotaMetrics != nil {
				oldQueryNodes.Remove(queryNodeMetric.ID)
				q.queryNodeMetrics[queryNodeMetric.ID] = queryNodeMetric.QuotaMetrics
			}
			if queryNodeMetric.CollectionMetrics != nil {
				numEntitiesLoaded = updateNumEntitiesLoaded(numEntitiesLoaded, queryNodeMetric.CollectionMetrics)
			}
		}

		// Empty and growing-only QueryViews need read quotas too. QN physical
		// metrics alone do not enumerate them. Keep released-but-resident views
		// covered until their cleanup completes.
		collections := q.loadedCollectionIDs()
		if resources := qvresource.Resource(); resources != nil {
			collections.Insert(resources.ShardViews.CollectionIDs()...)
			for collectionID := range resources.LoadConfigs.Snapshot().ConfigsMap() {
				collections.Insert(collectionID)
			}
		}

		q.readableCollections = make(map[int64]map[int64][]int64, 0)
		var rangeErr error
		collections.Range(func(collectionID int64) bool {
			coll, getErr := q.quotaCollection(ctx, collectionID)
			if getErr != nil {
				// skip limit check if the collection meta has been removed from rootcoord meta
				return true
			}
			collIDToPartIDs, ok := q.readableCollections[coll.DBID]
			if !ok {
				collIDToPartIDs = make(map[int64][]int64)
				q.readableCollections[coll.DBID] = collIDToPartIDs
			}
			collIDToPartIDs[collectionID] = append(collIDToPartIDs[collectionID],
				lo.Map(coll.Partitions, func(part *model.Partition, _ int) int64 { return part.PartitionID })...)
			q.collections.Insert(FormatCollectionKey(coll.DBID, coll.Name), collectionID)
			if numEntity, ok := numEntitiesLoaded[collectionID]; ok {
				if aggregateCollectionMetrics {
					numEntitiesLoadedByDB[coll.DBName] += numEntity
				} else {
					metrics.RootCoordNumEntities.WithLabelValues(coll.DBName, coll.Name, metrics.LoadedLabel).Set(float64(numEntity))
				}
			}
			return true
		})

		return rangeErr
	})
	// get Data cluster metrics
	group.Go(func() error {
		if q.localQuota != nil {
			return q.collectLocalQuotaData(ctx, oldDataNodes, aggregateCollectionMetrics, numEntitiesTotalByDB, indexedEntitiesByKey)
		}
		dataCoordTopology, err := getDataCoordTopology(ctx, q.mixCoord)
		if err != nil {
			return err
		}

		collections := typeutil.NewUniqueSet()
		for _, dataNodeMetric := range dataCoordTopology.Cluster.ConnectedDataNodes {
			if dataNodeMetric.QuotaMetrics != nil {
				oldDataNodes.Remove(dataNodeMetric.ID)
				q.dataNodeMetrics[dataNodeMetric.ID] = dataNodeMetric.QuotaMetrics
				collections.Insert(dataNodeMetric.QuotaMetrics.Effect.CollectionIDs...)
			}
		}

		datacoordQuotaCollections := make([]int64, 0)
		q.diskMu.Lock()
		if dataCoordTopology.Cluster.Self.QuotaMetrics != nil {
			q.dataCoordMetrics = dataCoordTopology.Cluster.Self.QuotaMetrics
			for metricCollection := range q.dataCoordMetrics.PartitionsBinlogSize {
				datacoordQuotaCollections = append(datacoordQuotaCollections, metricCollection)
			}
		}
		q.diskMu.Unlock()

		q.writableCollections = make(map[int64]map[int64][]int64, 0)
		var collectionMetrics map[int64]*metricsinfo.DataCoordCollectionInfo
		cm := dataCoordTopology.Cluster.Self.CollectionMetrics
		if cm != nil {
			collectionMetrics = cm.Collections
		}

		collections.Range(func(collectionID int64) bool {
			coll, getErr := q.quotaCollection(ctx, collectionID)
			if getErr != nil {
				// skip limit check if the collection meta has been removed from rootcoord meta
				return true
			}

			collIDToPartIDs, ok := q.writableCollections[coll.DBID]
			if !ok {
				collIDToPartIDs = make(map[int64][]int64)
				q.writableCollections[coll.DBID] = collIDToPartIDs
			}
			collIDToPartIDs[collectionID] = append(collIDToPartIDs[collectionID],
				lo.Map(coll.Partitions, func(part *model.Partition, _ int) int64 { return part.PartitionID })...)
			q.collections.Insert(FormatCollectionKey(coll.DBID, coll.Name), collectionID)
			return true
		})

		// DataNodes do not report their collections, so entity metrics follow DataCoord's.
		totalRows := make(map[int64]int64, len(collectionMetrics))
		indexInfo := make(map[int64][]*metricsinfo.DataCoordIndexInfo, len(collectionMetrics))
		for collectionID, collectionMetric := range collectionMetrics {
			totalRows[collectionID] = collectionMetric.NumEntitiesTotal
			indexInfo[collectionID] = collectionMetric.IndexInfo
		}
		q.publishEntities(ctx, totalRows, indexInfo, aggregateCollectionMetrics, numEntitiesTotalByDB, indexedEntitiesByKey)

		for _, collectionID := range datacoordQuotaCollections {
			if collections.Contain(collectionID) {
				continue
			}
			coll, getErr := q.quotaCollection(ctx, collectionID)
			if getErr != nil {
				// skip limit check if the collection meta has been removed from rootcoord meta
				continue
			}
			q.collections.Insert(FormatCollectionKey(coll.DBID, coll.Name), collectionID)
		}

		return nil
	})
	group.Go(func() error {
		dbs, err := q.meta.ListDatabases(ctx, typeutil.MaxTimestamp)
		if err != nil {
			return err
		}
		for _, db := range dbs {
			q.dbs.Insert(db.Name, db.ID)
		}
		return nil
	})

	err := group.Wait()
	if err != nil {
		return err
	}
	if aggregateCollectionMetrics {
		publishAggregateEntityMetrics(numEntitiesLoadedByDB, numEntitiesTotalByDB, indexedEntitiesByKey)
	}

	for oldDN := range oldDataNodes {
		metrics.RootCoordTtDelay.DeleteLabelValues(typeutil.DataNodeRole, strconv.FormatInt(oldDN, 10))
	}
	for oldQN := range oldQueryNodes {
		metrics.RootCoordTtDelay.DeleteLabelValues(typeutil.QueryNodeRole, strconv.FormatInt(oldQN, 10))
		metrics.RootCoordTtDelay.DeleteLabelValues(typeutil.StreamingNodeRole, strconv.FormatInt(oldQN, 10))
	}
	return nil
}

func getDbPropertyWithAction(db *model.Database, property string, actionFunc func(bool)) {
	if db == nil || property == "" || actionFunc == nil {
		return
	}
	if v := db.GetProperty(property); v != "" {
		if dbForceDenyDDLEnabled, err := strconv.ParseBool(v); err == nil {
			actionFunc(dbForceDenyDDLEnabled)
		} else {
			mlog.Warn(context.TODO(), "invalid configuration for database force deny DDL",
				mlog.String("config item", property),
				mlog.String("config value", v))
		}
	}
}

func (q *QuotaCenter) calculateDBDDLRates() {
	dbs, err := q.meta.ListDatabases(q.ctx, typeutil.MaxTimestamp)
	if err != nil {
		mlog.Warn(q.ctx, "get databases failed", mlog.Err(err))
		return
	}
	for _, db := range dbs {
		dbDDLKeysWithRatesType := map[string]typeutil.Set[internalpb.RateType]{
			common.DatabaseForceDenyDDLKey:           ddlRateTypes,
			common.DatabaseForceDenyCollectionDDLKey: typeutil.NewSet(internalpb.RateType_DDLCollection),
			common.DatabaseForceDenyPartitionDDLKey:  typeutil.NewSet(internalpb.RateType_DDLPartition),
			common.DatabaseForceDenyIndexDDLKey:      typeutil.NewSet(internalpb.RateType_DDLIndex),
			common.DatabaseForceDenyFlushDDLKey:      typeutil.NewSet(internalpb.RateType_DDLFlush),
			common.DatabaseForceDenyCompactionDDLKey: typeutil.NewSet(internalpb.RateType_DDLCompaction),
		}

		for ddlKey, rateTypes := range dbDDLKeysWithRatesType {
			getDbPropertyWithAction(db, ddlKey, func(enabled bool) {
				if enabled {
					dbLimiters := q.rateLimiter.GetOrCreateDatabaseLimiters(db.ID,
						newParamLimiterFunc(internalpb.RateScope_Database, allOps))
					updateLimiter(dbLimiters, GetEarliestLimiter(), &LimiterRange{
						RateScope:        internalpb.RateScope_Database,
						OpType:           ddl,
						IncludeRateTypes: rateTypes,
					})
					dbLimiters.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToDDL, &rlinternal.QuotaStateInfo{
						ErrorCode: commonpb.ErrorCode_ForceDeny,
						Reason:    "force deny DDL in database properties",
					})
				}
			})
		}
	}
}

// forceDenyWriting sets dml rates to 0 to reject all dml requests.
func (q *QuotaCenter) forceDenyWriting(errorCode commonpb.ErrorCode, cluster bool, dbIDs, collectionIDs []int64, col2partitionIDs map[int64][]int64, denyReason string) error {
	var excludeRange typeutil.Set[internalpb.RateType]
	if errorCode == commonpb.ErrorCode_DiskQuotaExhausted {
		excludeRange = typeutil.NewSet(internalpb.RateType_DMLDelete)
	}
	if cluster {
		clusterLimiters := q.rateLimiter.GetRootLimiters()
		updateLimiter(clusterLimiters, GetEarliestLimiter(), &LimiterRange{
			RateScope:        internalpb.RateScope_Cluster,
			OpType:           dml,
			ExcludeRateTypes: excludeRange,
		})
		clusterLimiters.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{
			ErrorCode: errorCode,
			Reason:    denyReason,
		})
	}

	for _, dbID := range dbIDs {
		dbLimiters := q.rateLimiter.GetDatabaseLimiters(dbID)
		if dbLimiters == nil {
			mlog.Warn(q.ctx, "db limiter not found of db ID", mlog.FieldDbID(dbID))
			continue
		}
		updateLimiter(dbLimiters, GetEarliestLimiter(), &LimiterRange{
			RateScope:        internalpb.RateScope_Database,
			OpType:           dml,
			ExcludeRateTypes: excludeRange,
		})
		dbLimiters.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{
			ErrorCode: errorCode,
			Reason:    denyReason,
		})
	}

	for _, collectionID := range collectionIDs {
		dbID, ok := q.collectionIDToDBID.Get(collectionID)
		if !ok {
			mlog.Warn(q.ctx, "cannot find db for collection", mlog.Int64("collection", collectionID))
			continue
		}
		collectionLimiter := q.rateLimiter.GetCollectionLimiters(dbID, collectionID)
		if collectionLimiter == nil {
			mlog.Warn(q.ctx, "collection limiter not found of collection ID",
				mlog.FieldDbID(dbID),
				mlog.FieldCollectionID(collectionID))
			continue
		}
		q.recordLocalQuotaEffect(collectionID)
		updateLimiter(collectionLimiter, GetEarliestLimiter(), &LimiterRange{
			RateScope:        internalpb.RateScope_Collection,
			OpType:           dml,
			ExcludeRateTypes: excludeRange,
		})
		collectionLimiter.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{
			ErrorCode: errorCode,
			Reason:    denyReason,
		})
	}

	for collectionID, partitionIDs := range col2partitionIDs {
		for _, partitionID := range partitionIDs {
			dbID, ok := q.collectionIDToDBID.Get(collectionID)
			if !ok {
				mlog.Warn(q.ctx, "cannot find db for collection", mlog.Int64("collection", collectionID))
				continue
			}
			partitionLimiter := q.rateLimiter.GetPartitionLimiters(dbID, collectionID, partitionID)
			if partitionLimiter == nil {
				mlog.Warn(q.ctx, "partition limiter not found of partition ID",
					mlog.FieldDbID(dbID),
					mlog.FieldCollectionID(collectionID),
					mlog.FieldPartitionID(partitionID))
				continue
			}
			q.recordLocalQuotaEffect(collectionID)
			updateLimiter(partitionLimiter, GetEarliestLimiter(), &LimiterRange{
				RateScope:        internalpb.RateScope_Partition,
				OpType:           dml,
				ExcludeRateTypes: excludeRange,
			})
			partitionLimiter.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToWrite, &rlinternal.QuotaStateInfo{
				ErrorCode: errorCode,
				Reason:    denyReason,
			})
		}
	}

	if cluster || len(dbIDs) > 0 || len(collectionIDs) > 0 || len(col2partitionIDs) > 0 {
		mlog.RatedWarn(q.ctx, rate.Limit(30), "QuotaCenter force to deny writing",
			mlog.Bool("cluster", cluster),
			mlog.Int64s("dbIDs", dbIDs),
			q.quotaCollectionLogField("collectionIDs", collectionIDs),
			mlog.Any("partitionIDs", col2partitionIDs),
			mlog.String("errorCode", errorCode.String()),
			mlog.String("denyReason", denyReason))
	}

	return nil
}

// The local path can cover a large catalog in one protection event.
func (q *QuotaCenter) quotaCollectionLogField(label string, ids []int64) mlog.Field {
	if q.localQuota != nil {
		return mlog.Int("collectionNum", len(ids))
	}
	return mlog.Int64s(label, ids)
}

// forceDenyReading sets dql rates to 0 to reject all dql requests.
func (q *QuotaCenter) forceDenyReading(errorCode commonpb.ErrorCode, cluster bool, dbIDs []int64, denyReason string) {
	if cluster {
		var collectionIDs []int64
		denied := 0
		for dbID, collectionIDToPartIDs := range q.readableCollections {
			for collectionID := range collectionIDToPartIDs {
				collectionLimiter := q.rateLimiter.GetCollectionLimiters(dbID, collectionID)
				q.recordLocalQuotaEffect(collectionID)
				updateLimiter(collectionLimiter, GetEarliestLimiter(), &LimiterRange{
					RateScope: internalpb.RateScope_Collection,
					OpType:    dql,
				})
				collectionLimiter.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToRead, &rlinternal.QuotaStateInfo{
					ErrorCode: errorCode,
					Reason:    denyReason,
				})
				denied++
				if q.localQuota == nil {
					collectionIDs = append(collectionIDs, collectionID)
				}
			}
		}
		collections := mlog.Int("collectionNum", denied)
		if q.localQuota == nil {
			collections = mlog.Int64s("collectionIDs", collectionIDs)
		}
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter force to deny reading",
			collections,
			mlog.String("errorCode", errorCode.String()),
			mlog.String("denyReason", denyReason))
	}

	if len(dbIDs) > 0 {
		for _, dbID := range dbIDs {
			dbLimiters := q.rateLimiter.GetDatabaseLimiters(dbID)
			if dbLimiters == nil {
				mlog.Warn(q.ctx, "db limiter not found of db ID", mlog.FieldDbID(dbID))
				continue
			}
			updateLimiter(dbLimiters, GetEarliestLimiter(), &LimiterRange{
				RateScope: internalpb.RateScope_Database,
				OpType:    dql,
			})
			dbLimiters.GetQuotaStates().Insert(milvuspb.QuotaState_DenyToRead, &rlinternal.QuotaStateInfo{
				ErrorCode: errorCode,
				Reason:    denyReason,
			})
			mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter force to deny reading",
				mlog.Int64s("dbIDs", dbIDs),
				mlog.String("errorCode", errorCode.String()),
				mlog.String("denyReason", denyReason))
		}
	}
}

// guaranteeMinRate make sure the rate will not be less than the min rate,
// and reports whether it raised the rate.
func (q *QuotaCenter) guaranteeMinRate(minRate float64, rt internalpb.RateType, rln *rlinternal.RateLimiterNode) bool {
	v, ok := rln.GetLimiters().Get(rt)
	if ok && minRate > 0 && v.Limit() < Limit(minRate) {
		v.SetLimit(Limit(minRate))
		return true
	}
	return false
}

func (q *QuotaCenter) getDenyReadingDBs() map[int64]struct{} {
	dbIDs := make(map[int64]struct{})
	for _, dbID := range q.quotaDatabaseIDs() {
		if db, err := q.meta.GetDatabaseByID(q.ctx, dbID, typeutil.MaxTimestamp); err == nil {
			if v := db.GetProperty(common.DatabaseForceDenyReadingKey); v != "" {
				if dbForceDenyReadingEnabled, err := strconv.ParseBool(v); err == nil {
					if dbForceDenyReadingEnabled {
						dbIDs[dbID] = struct{}{}
					}
				} else {
					mlog.Warn(q.ctx, "invalid configuration for database force deny reading",
						mlog.String("config item", common.DatabaseForceDenyReadingKey),
						mlog.String("config value", v))
				}
			}
		}
	}
	return dbIDs
}

// calculateReadRates calculates and sets dql rates.
func (q *QuotaCenter) calculateReadRates() error {
	if Params.QuotaConfig.ForceDenyReading.GetAsBool() {
		q.forceDenyReading(commonpb.ErrorCode_ForceDeny, true, []int64{}, "config force deny reading")
		return nil
	}

	deniedDatabaseIDs := q.getDenyReadingDBs()
	if len(deniedDatabaseIDs) != 0 {
		q.forceDenyReading(commonpb.ErrorCode_ForceDeny, false, maps.Keys(deniedDatabaseIDs), "force deny reading in database properties")
	}
	return nil
}

func (q *QuotaCenter) getDenyWritingDBs() map[int64]struct{} {
	dbIDs := make(map[int64]struct{})
	for _, dbID := range q.quotaDatabaseIDs() {
		if db, err := q.meta.GetDatabaseByID(q.ctx, dbID, typeutil.MaxTimestamp); err == nil {
			if v := db.GetProperty(common.DatabaseForceDenyWritingKey); v != "" {
				if dbForceDenyWritingEnabled, err := strconv.ParseBool(v); err == nil {
					if dbForceDenyWritingEnabled {
						dbIDs[dbID] = struct{}{}
					}
				} else {
					mlog.Warn(q.ctx, "invalid configuration for database force deny writing",
						mlog.String("config item", common.DatabaseForceDenyWritingKey),
						mlog.String("config value", v))
				}
			}
		}
	}
	return dbIDs
}

// calculateWriteRates calculates and sets dml rates.
func (q *QuotaCenter) calculateWriteRates() error {
	// check force deny writing of cluster level
	if Params.QuotaConfig.ForceDenyWriting.GetAsBool() {
		return q.forceDenyWriting(commonpb.ErrorCode_ForceDeny, true, nil, nil, nil, "config force deny writing")
	}

	// check force deny writing of db level
	dbIDs := q.getDenyWritingDBs()
	if len(dbIDs) != 0 {
		if err := q.forceDenyWriting(commonpb.ErrorCode_ForceDeny, false, maps.Keys(dbIDs), nil, nil, "force deny writing in database properties"); err != nil {
			return err
		}
	}

	if err := q.checkDiskQuota(dbIDs); err != nil {
		return err
	}

	ts, err := q.tsoAllocator.GenerateTSO(1)
	if err != nil {
		return err
	}

	collectionFactors := make(map[int64]float64)
	updateCollectionFactor := func(factors map[int64]float64) {
		for collection, factor := range factors {
			currentFactor, ok := collectionFactors[collection]
			if !ok || currentFactor > factor {
				collectionFactors[collection] = factor
			}
		}
	}

	ttFactors := q.getTimeTickDelayFactor(ts)
	updateCollectionFactor(ttFactors)
	memFactors := q.getMemoryFactor()
	updateCollectionFactor(memFactors)
	growingSegFactors := q.getGrowingSegmentsSizeFactor()
	updateCollectionFactor(growingSegFactors)
	l0Factors := q.getL0SegmentsSizeFactor()
	updateCollectionFactor(l0Factors)
	deleteBufferRowCountFactors := q.getDeleteBufferRowCountFactor()
	updateCollectionFactor(deleteBufferRowCountFactors)
	deleteBufferSizeFactors := q.getDeleteBufferSizeFactor()
	updateCollectionFactor(deleteBufferSizeFactors)

	ttCollections := make([]int64, 0)
	memoryCollections := make([]int64, 0)

	// Get factorChangeThreshold
	factorChangeThreshold := Params.QuotaConfig.FactorChangeThreshold.GetAsFloat()
	prevFactors := q.prevFactors
	q.prevFactors = make(map[int64]float64, len(collectionFactors))

	for collection, factor := range collectionFactors {
		metrics.RootCoordRateLimitRatio.WithLabelValues(strconv.FormatInt(collection, 10)).Set(1 - factor)
		if factor <= 0 {
			if _, ok := ttFactors[collection]; ok && factor == ttFactors[collection] {
				// factor comes from ttFactor
				ttCollections = append(ttCollections, collection)
			} else {
				memoryCollections = append(memoryCollections, collection)
			}
		}

		dbID, ok := q.collectionIDToDBID.Get(collection)
		if !ok {
			mlog.Warn(q.ctx, "cannot find db for collection", mlog.Int64("collection", collection))
			continue
		}
		collectionLimiter := q.rateLimiter.GetCollectionLimiters(dbID, collection)
		if collectionLimiter == nil {
			return merr.WrapErrServiceInternalMsg("collection limiter not found: %d", collection)
		}

		// Reuse the previous factor if the new one differs by less than FactorChangeThreshold, unless the new one lifts
		// the throttling (factor 1). resetAllCurrentRates rebuilt the limiters at baseLimit, so always set the rate.
		if prevFactor := prevFactors[collection]; factor < 1 && math.Abs(factor-prevFactor) < factorChangeThreshold*prevFactor {
			factor = prevFactor
		}
		q.prevFactors[collection] = factor

		changed := false
		limiter := collectionLimiter.GetLimiters()
		for _, rt := range []internalpb.RateType{
			internalpb.RateType_DMLInsert,
			internalpb.RateType_DMLDelete,
		} {
			v, ok := limiter.Get(rt)
			if !ok || v.Limit() == Inf {
				continue
			}
			newRate := v.Limit() * Limit(factor)
			changed = changed || newRate != v.Limit()
			v.SetLimit(newRate)
		}

		collectionProps := q.getCollectionLimitProperties(collection)
		insertRaised := q.guaranteeMinRate(getCollectionRateLimitConfig(collectionProps, common.CollectionInsertRateMinKey),
			internalpb.RateType_DMLInsert, collectionLimiter)
		deleteRaised := q.guaranteeMinRate(getCollectionRateLimitConfig(collectionProps, common.CollectionDeleteRateMinKey),
			internalpb.RateType_DMLDelete, collectionLimiter)
		// A neutral factor, such as a short time tick delay, leaves the
		// limiters at their baseline, so the next round need not reset them.
		if changed || insertRaised || deleteRaised {
			q.recordLocalQuotaEffect(collection)
		}
		if factor < 1.0 {
			mlog.RatedDebug(q.ctx, rate.Limit(10), "QuotaCenter cool write rates off done",
				mlog.FieldCollectionID(collection),
				mlog.Float64("factor", factor))
		}
	}

	if len(ttCollections) > 0 {
		if err = q.forceDenyWriting(commonpb.ErrorCode_TimeTickLongDelay, false, nil, ttCollections, nil, "force deny writing for time tick delay"); err != nil {
			mlog.Warn(q.ctx, "fail to force deny writing for time tick delay", mlog.Err(err))
			return err
		}
	}
	if len(memoryCollections) > 0 {
		if err = q.forceDenyWriting(commonpb.ErrorCode_MemoryQuotaExhausted, false, nil, memoryCollections, nil, "force deny writing for memory quota exceeded"); err != nil {
			mlog.Warn(q.ctx, "fail to force deny writing for memory quota", mlog.Err(err))
			return err
		}
	}

	return nil
}

func (q *QuotaCenter) getTimeTickDelayFactor(ts Timestamp) map[int64]float64 {
	if !Params.QuotaConfig.TtProtectionEnabled.GetAsBool() {
		return make(map[int64]float64)
	}

	maxDelay := Params.QuotaConfig.MaxTimeTickDelay.GetAsDuration(time.Second)
	if maxDelay < 0 {
		// < 0 means disable tt protection
		return make(map[int64]float64)
	}

	collectionsMaxDelay := make(map[int64]time.Duration)
	updateCollectionDelay := func(delay time.Duration, collections []int64) {
		for _, collection := range collections {
			currentDelay, ok := collectionsMaxDelay[collection]
			if !ok || currentDelay < delay {
				collectionsMaxDelay[collection] = delay
			}
		}
	}

	t1, _ := tsoutil.ParseTS(ts)
	for nodeID, metric := range q.queryNodeMetrics {
		if metric.Fgm.NumFlowGraph > 0 && metric.Fgm.MinFlowGraphChannel != "" {
			t2, _ := tsoutil.ParseTS(metric.Fgm.MinFlowGraphTt)
			delay := t1.Sub(t2)
			updateCollectionDelay(delay, metric.Effect.CollectionIDs)
			metrics.RootCoordTtDelay.WithLabelValues(typeutil.QueryNodeRole, strconv.FormatInt(nodeID, 10)).Set(float64(delay.Milliseconds()))
		}
		if metric.StreamingQuota != nil {
			// If the query node is embedded in streaming node,
			// we also need to use the wal's metrics to calculate the delay.
			var maxDelay time.Duration
			for _, wal := range metric.StreamingQuota.WALs {
				t2, _ := tsoutil.ParseTS(wal.RecoveryTimeTick)
				delay := t1.Sub(t2)
				if maxDelay < delay {
					maxDelay = delay
				}
				// Update all collections work on this pchannel.
				pchannelInfo := channel.StaticPChannelStatsManager.MustGet().GetPChannelStats(wal.Channel)
				updateCollectionDelay(delay, pchannelInfo.CollectionIDs())
			}
			if maxDelay > 0 {
				metrics.RootCoordTtDelay.WithLabelValues(typeutil.StreamingNodeRole, strconv.FormatInt(nodeID, 10)).Set(float64(maxDelay.Milliseconds()))
			}
		}
	}
	for nodeID, metric := range q.dataNodeMetrics {
		if metric.Fgm.NumFlowGraph > 0 && metric.Fgm.MinFlowGraphChannel != "" {
			t2, _ := tsoutil.ParseTS(metric.Fgm.MinFlowGraphTt)
			delay := t1.Sub(t2)
			updateCollectionDelay(delay, metric.Effect.CollectionIDs)
			metrics.RootCoordTtDelay.WithLabelValues(typeutil.DataNodeRole, strconv.FormatInt(nodeID, 10)).Set(float64(delay.Milliseconds()))
		}
	}

	collectionFactor := make(map[int64]float64)
	for collectionID, curMaxDelay := range collectionsMaxDelay {
		if curMaxDelay.Nanoseconds() >= maxDelay.Nanoseconds() {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter force deny writing due to long timeTick delay",
				mlog.FieldCollectionID(collectionID),
				mlog.Time("curTs", t1),
				mlog.Duration("delay", curMaxDelay),
				mlog.Duration("MaxDelay", maxDelay))
			mlog.RatedInfo(q.ctx, rate.Limit(10), "DataNode and QueryNode Metrics",
				mlog.Any("QueryNodeMetrics", q.queryNodeMetrics),
				mlog.Any("DataNodeMetrics", q.dataNodeMetrics))
			collectionFactor[collectionID] = 0
			continue
		}
		factor := float64(maxDelay.Nanoseconds()-curMaxDelay.Nanoseconds()) / float64(maxDelay.Nanoseconds())
		if factor <= 0.95 {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: limit writing due to long timeTick delay",
				mlog.FieldCollectionID(collectionID),
				mlog.Time("curTs", t1),
				mlog.Duration("delay", curMaxDelay),
				mlog.Duration("MaxDelay", maxDelay),
				mlog.Float64("factor", factor))
			collectionFactor[collectionID] = factor
			continue
		}
		collectionFactor[collectionID] = 1.0
	}

	return collectionFactor
}

// getMemoryFactor checks whether any node has memory resource issue,
// and return the factor according to max memory water level.
// For QueryNodes it also checks the average memory water level over the
// nodes that serve each collection, and returns the smaller factor.
func (q *QuotaCenter) getMemoryFactor() map[int64]float64 {
	if !Params.QuotaConfig.MemProtectionEnabled.GetAsBool() {
		return make(map[int64]float64)
	}

	dataNodeMemoryLowWaterLevel := Params.QuotaConfig.DataNodeMemoryLowWaterLevel.GetAsFloat()
	dataNodeMemoryHighWaterLevel := Params.QuotaConfig.DataNodeMemoryHighWaterLevel.GetAsFloat()
	queryNodeMemoryLowWaterLevel := Params.QuotaConfig.QueryNodeMemoryLowWaterLevel.GetAsFloat()
	queryNodeMemoryHighWaterLevel := Params.QuotaConfig.QueryNodeMemoryHighWaterLevel.GetAsFloat()
	queryNodeMemoryAvgLowWaterLevel := Params.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.GetAsFloat()
	queryNodeMemoryAvgHighWaterLevel := Params.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.GetAsFloat()

	collectionFactor := make(map[int64]float64)
	updateCollectionFactor := func(factor float64, collections []int64) {
		for _, collection := range collections {
			currentFactor, ok := collectionFactor[collection]
			if !ok || currentFactor > factor {
				collectionFactor[collection] = factor
			}
		}
	}
	// Memory usage summed over the QueryNodes that serve each collection,
	// used for the average water level check.
	type memoryUsage struct {
		used  uint64
		total uint64
	}
	collectionMemory := make(map[int64]memoryUsage)
	for _, metric := range q.queryNodeMetrics {
		for _, collection := range metric.Effect.CollectionIDs {
			usage := collectionMemory[collection]
			usage.used += metric.Hms.MemoryUsage
			usage.total += metric.Hms.Memory
			collectionMemory[collection] = usage
		}
	}
	for collection, usage := range collectionMemory {
		if usage.total == 0 {
			continue
		}
		avgWaterLevel := float64(usage.used) / float64(usage.total)
		if avgWaterLevel <= queryNodeMemoryAvgLowWaterLevel {
			continue
		}
		factor := float64(0)
		if avgWaterLevel < queryNodeMemoryAvgHighWaterLevel {
			factor = (queryNodeMemoryAvgHighWaterLevel - avgWaterLevel) / (queryNodeMemoryAvgHighWaterLevel - queryNodeMemoryAvgLowWaterLevel)
		}
		if current, ok := collectionFactor[collection]; !ok || current > factor {
			collectionFactor[collection] = factor
		}
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode average memory exceeds water level, limit writing rate",
			mlog.FieldCollectionID(collection),
			mlog.Uint64("UsedMem", usage.used),
			mlog.Uint64("TotalMem", usage.total),
			mlog.Float64("avgWatermark", avgWaterLevel),
			mlog.Float64("lowWatermark", queryNodeMemoryAvgLowWaterLevel),
			mlog.Float64("highWatermark", queryNodeMemoryAvgHighWaterLevel),
			mlog.Float64("factor", factor))
	}

	denyAllLoaded := Params.QuotaConfig.MemProtectionDenyAllLoaded.GetAsBool()
	queryNodeOverHighWater := false
	for nodeID, metric := range q.queryNodeMetrics {
		memoryWaterLevel := float64(metric.Hms.MemoryUsage) / float64(metric.Hms.Memory)
		if memoryWaterLevel <= queryNodeMemoryLowWaterLevel {
			continue
		}
		if memoryWaterLevel >= queryNodeMemoryHighWaterLevel {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode memory to high water level",
				mlog.String("Node", fmt.Sprintf("%s-%d", typeutil.QueryNodeRole, nodeID)),
				q.quotaCollectionLogField("collections", metric.Effect.CollectionIDs),
				mlog.Uint64("UsedMem", metric.Hms.MemoryUsage),
				mlog.Uint64("TotalMem", metric.Hms.Memory),
				mlog.Float64("curWatermark", memoryWaterLevel),
				mlog.Float64("lowWatermark", queryNodeMemoryLowWaterLevel),
				mlog.Float64("highWatermark", queryNodeMemoryHighWaterLevel),
				mlog.Bool("denyAllLoadedCollections", denyAllLoaded))
			if denyAllLoaded {
				queryNodeOverHighWater = true
			} else {
				updateCollectionFactor(0, metric.Effect.CollectionIDs)
			}
			continue
		}
		factor := (queryNodeMemoryHighWaterLevel - memoryWaterLevel) / (queryNodeMemoryHighWaterLevel - queryNodeMemoryLowWaterLevel)
		updateCollectionFactor(factor, metric.Effect.CollectionIDs)
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode memory to low water level, limit writing rate",
			mlog.String("Node", fmt.Sprintf("%s-%d", typeutil.QueryNodeRole, nodeID)),
			q.quotaCollectionLogField("collections", metric.Effect.CollectionIDs),
			mlog.Uint64("UsedMem", metric.Hms.MemoryUsage),
			mlog.Uint64("TotalMem", metric.Hms.Memory),
			mlog.Float64("curWatermark", memoryWaterLevel),
			mlog.Float64("lowWatermark", queryNodeMemoryLowWaterLevel),
			mlog.Float64("highWatermark", queryNodeMemoryHighWaterLevel))
	}
	if queryNodeOverHighWater {
		updateCollectionFactor(0, q.loadedCollectionIDs().Collect())
	}
	for nodeID, metric := range q.dataNodeMetrics {
		memoryWaterLevel := float64(metric.Hms.MemoryUsage) / float64(metric.Hms.Memory)
		if memoryWaterLevel <= dataNodeMemoryLowWaterLevel {
			continue
		}
		if memoryWaterLevel >= dataNodeMemoryHighWaterLevel {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: DataNode memory to high water level",
				mlog.String("Node", fmt.Sprintf("%s-%d", typeutil.DataNodeRole, nodeID)),
				q.quotaCollectionLogField("collections", metric.Effect.CollectionIDs),
				mlog.Uint64("UsedMem", metric.Hms.MemoryUsage),
				mlog.Uint64("TotalMem", metric.Hms.Memory),
				mlog.Float64("curWatermark", memoryWaterLevel),
				mlog.Float64("lowWatermark", dataNodeMemoryLowWaterLevel),
				mlog.Float64("highWatermark", dataNodeMemoryHighWaterLevel))
			updateCollectionFactor(0, metric.Effect.CollectionIDs)
			continue
		}
		factor := (dataNodeMemoryHighWaterLevel - memoryWaterLevel) / (dataNodeMemoryHighWaterLevel - dataNodeMemoryLowWaterLevel)
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: DataNode memory to low water level, limit writing rate",
			mlog.String("Node", fmt.Sprintf("%s-%d", typeutil.DataNodeRole, nodeID)),
			q.quotaCollectionLogField("collections", metric.Effect.CollectionIDs),
			mlog.Uint64("UsedMem", metric.Hms.MemoryUsage),
			mlog.Uint64("TotalMem", metric.Hms.Memory),
			mlog.Float64("curWatermark", memoryWaterLevel),
			mlog.Float64("lowWatermark", dataNodeMemoryLowWaterLevel),
			mlog.Float64("highWatermark", dataNodeMemoryHighWaterLevel))
		updateCollectionFactor(factor, metric.Effect.CollectionIDs)
	}
	return collectionFactor
}

func (q *QuotaCenter) getGrowingSegmentsSizeFactor() map[int64]float64 {
	if !Params.QuotaConfig.GrowingSegmentsSizeProtectionEnabled.GetAsBool() {
		return make(map[int64]float64)
	}

	low := Params.QuotaConfig.GrowingSegmentsSizeLowWaterLevel.GetAsFloat()
	high := Params.QuotaConfig.GrowingSegmentsSizeHighWaterLevel.GetAsFloat()

	collectionFactor := make(map[int64]float64)
	updateCollectionFactor := func(factor float64, collections []int64) {
		for _, collection := range collections {
			currentFactor, ok := collectionFactor[collection]
			if !ok || currentFactor > factor {
				collectionFactor[collection] = factor
			}
		}
	}
	for nodeID, metric := range q.queryNodeMetrics {
		cur := float64(metric.GrowingSegmentsSize) / float64(metric.Hms.Memory)
		if cur <= low {
			continue
		}
		factor := (high - cur) / (high - low)
		if factor < Params.QuotaConfig.GrowingSegmentsSizeMinRateRatio.GetAsFloat() {
			factor = Params.QuotaConfig.GrowingSegmentsSizeMinRateRatio.GetAsFloat()
		}
		updateCollectionFactor(factor, metric.Effect.CollectionIDs)
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode growing segments size exceeds watermark, limit writing rate",
			mlog.String("Node", fmt.Sprintf("%s-%d", typeutil.QueryNodeRole, nodeID)),
			q.quotaCollectionLogField("collections", metric.Effect.CollectionIDs),
			mlog.Int64("segmentsSize", metric.GrowingSegmentsSize),
			mlog.Uint64("TotalMem", metric.Hms.Memory),
			mlog.Float64("highWatermark", high),
			mlog.Float64("lowWatermark", low),
			mlog.Float64("factor", factor))
	}
	return collectionFactor
}

// getL0SegmentsSizeFactor checks wether any collection
func (q *QuotaCenter) getL0SegmentsSizeFactor() map[int64]float64 {
	if !Params.QuotaConfig.L0SegmentRowCountProtectionEnabled.GetAsBool() {
		return nil
	}

	L0DeleteCountLowWaterLevel := Params.QuotaConfig.L0SegmentRowCountLowWaterLevel.GetAsInt64()
	L0DeleteCountHighWaterLevel := Params.QuotaConfig.L0SegmentRowCountHighWaterLevel.GetAsInt64()

	collectionFactor := make(map[int64]float64)
	for collectionID, l0DeleteCount := range q.dataCoordMetrics.CollectionL0RowCount {
		if l0DeleteCount < L0DeleteCountLowWaterLevel {
			continue
		}
		factor := float64(L0DeleteCountHighWaterLevel-l0DeleteCount) / float64(L0DeleteCountHighWaterLevel-L0DeleteCountLowWaterLevel)
		collectionFactor[collectionID] = factor
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: DataCoord L0 segments deleted entries number exceeds watermark, limit writing rate",
			mlog.Int64("collection", collectionID),
			mlog.Int64("L0 delete count", l0DeleteCount),
			mlog.Int64("lowWatermark", L0DeleteCountLowWaterLevel),
			mlog.Int64("highWatermark", L0DeleteCountHighWaterLevel),
			mlog.Float64("factor", factor))
	}
	return collectionFactor
}

func (q *QuotaCenter) getDeleteBufferRowCountFactor() map[int64]float64 {
	if !Params.QuotaConfig.DeleteBufferRowCountProtectionEnabled.GetAsBool() {
		return nil
	}

	deleteBufferRowCountLowWaterLevel := Params.QuotaConfig.DeleteBufferRowCountLowWaterLevel.GetAsInt64()
	deleteBufferRowCountHighWaterLevel := Params.QuotaConfig.DeleteBufferRowCountHighWaterLevel.GetAsInt64()

	deleteBufferNum := make(map[int64]int64)
	for _, queryNodeMetrics := range q.queryNodeMetrics {
		for collectionID, num := range queryNodeMetrics.DeleteBufferInfo.CollectionDeleteBufferNum {
			deleteBufferNum[collectionID] += num
		}
	}

	collectionFactor := make(map[int64]float64)
	for collID, rowCount := range deleteBufferNum {
		if rowCount < deleteBufferRowCountLowWaterLevel {
			continue
		}
		factor := float64(deleteBufferRowCountHighWaterLevel-rowCount) / float64(deleteBufferRowCountHighWaterLevel-deleteBufferRowCountLowWaterLevel)
		collectionFactor[collID] = factor
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode deleteBuffer entries number exceeds watermark, limit writing rate",
			mlog.Int64("collection", collID),
			mlog.Int64("deletebuffer entriesNum", rowCount),
			mlog.Int64("lowWatermark", deleteBufferRowCountLowWaterLevel),
			mlog.Int64("highWatermark", deleteBufferRowCountHighWaterLevel),
			mlog.Float64("factor", factor))
	}
	return collectionFactor
}

func (q *QuotaCenter) getDeleteBufferSizeFactor() map[int64]float64 {
	if !Params.QuotaConfig.DeleteBufferSizeProtectionEnabled.GetAsBool() {
		return nil
	}

	deleteBufferSizeLowWaterLevel := Params.QuotaConfig.DeleteBufferSizeLowWaterLevel.GetAsInt64()
	deleteBufferSizeHighWaterLevel := Params.QuotaConfig.DeleteBufferSizeHighWaterLevel.GetAsInt64()

	deleteBufferSize := make(map[int64]int64)
	for _, queryNodeMetrics := range q.queryNodeMetrics {
		for collectionID, size := range queryNodeMetrics.DeleteBufferInfo.CollectionDeleteBufferSize {
			deleteBufferSize[collectionID] += size
		}
	}

	collectionFactor := make(map[int64]float64)
	for collID, bufferSize := range deleteBufferSize {
		if bufferSize < deleteBufferSizeLowWaterLevel {
			continue
		}
		factor := float64(deleteBufferSizeHighWaterLevel-bufferSize) / float64(deleteBufferSizeHighWaterLevel-deleteBufferSizeLowWaterLevel)
		collectionFactor[collID] = factor
		mlog.RatedWarn(q.ctx, rate.Limit(10), "QuotaCenter: QueryNode deleteBuffer size exceeds watermark, limit writing rate",
			mlog.Int64("collection", collID),
			mlog.Int64("deletebuffer size", bufferSize),
			mlog.Int64("lowWatermark", deleteBufferSizeLowWaterLevel),
			mlog.Int64("highWatermark", deleteBufferSizeHighWaterLevel),
			mlog.Float64("factor", factor))
	}
	return collectionFactor
}

// calculateRates calculates target rates by different strategies.
func (q *QuotaCenter) calculateRates() error {
	err := q.resetAllCurrentRates()
	if err != nil {
		mlog.Warn(q.ctx, "QuotaCenter resetAllCurrentRates failed", mlog.Err(err))
		return err
	}

	// Check KMS key states and deny access for revoked databases
	err = q.calculateEzStates()
	if err != nil {
		mlog.Warn(q.ctx, "QuotaCenter calculateEzStates failed", mlog.Err(err))
		return err
	}

	err = q.calculateWriteRates()
	if err != nil {
		mlog.Warn(q.ctx, "QuotaCenter calculateWriteRates failed", mlog.Err(err))
		return err
	}
	err = q.calculateReadRates()
	if err != nil {
		mlog.Warn(q.ctx, "QuotaCenter calculateReadRates failed", mlog.Err(err))
		return err
	}

	q.calculateDBDDLRates()

	// log.Debug("QuotaCenter calculates rate done", mlog.Any("rates", q.currentRates))
	return q.finishLocalQuotaCalculation()
}

func (q *QuotaCenter) calculateEzStates() error {
	if q.keyManager != nil {
		revokedDBs, err := q.keyManager.GetRevokedDatabases()
		if err != nil {
			mlog.Warn(q.ctx, "QuotaCenter calculateEzStates failed", mlog.Err(err))
			return err
		}
		if len(revokedDBs) > 0 {
			// Deny writing for revoked databases
			if err := q.forceDenyWriting(commonpb.ErrorCode_ForceDeny, false, revokedDBs, nil, nil, "kms key revoked or disabled"); err != nil {
				return err
			}

			// Deny reading for revoked databases
			q.forceDenyReading(commonpb.ErrorCode_ForceDeny, false, revokedDBs, "kms key revoked or disabled")
		}
	}
	return nil
}

func (q *QuotaCenter) resetAllCurrentRates() error {
	if q.localQuota != nil {
		return q.resetLocalQuotaRates()
	}
	clusterRates := quotaRateValues(internalpb.RateScope_Cluster)
	databaseRates := quotaRateValues(internalpb.RateScope_Database)
	collectionRates := quotaRateValues(internalpb.RateScope_Collection)
	partitionRates := quotaRateValues(internalpb.RateScope_Partition)
	enablePartitionRateLimit := false
	for _, value := range partitionRates {
		enablePartitionRateLimit = enablePartitionRateLimit || value != Inf
	}

	// Only the quota loop mutates this calculation tree. Wire snapshots contain
	// copied values, never aliases to the mutable limiters or quota states.
	root := q.rateLimiter.GetRootLimiters()
	resetQuotaLimiter(root, clusterRates, false)
	partitions := q.quotaPartitionSnapshot(enablePartitionRateLimit)
	// Build the collection-to-DB mapping from the same metadata snapshot as the
	// limiter tree. Node metrics omit unloaded or unflushed collections, while
	// WAL lag protection still covers every collection on a pchannel.
	for dbID, collections := range partitions {
		for collectionID := range collections {
			q.collectionIDToDBID.Insert(collectionID, dbID)
		}
	}
	root.GetChildren().Range(func(dbID int64, _ *rlinternal.RateLimiterNode) bool {
		if _, exists := partitions[dbID]; !exists {
			root.GetChildren().Remove(dbID)
		}
		return true
	})

	// Reuse scratch maps across collections; no per-collection rate map/set.
	livePartitions := make(map[int64]struct{})
	newDatabaseLimiter := newParamLimiterFunc(internalpb.RateScope_Database, allOps)
	newCollectionLimiter := newParamLimiterFunc(internalpb.RateScope_Collection, allOps)
	newPartitionLimiter := newParamLimiterFunc(internalpb.RateScope_Partition, allOps)
	for dbID, collections := range partitions {
		dbLimiter := q.rateLimiter.GetOrCreateDatabaseLimiters(dbID, newDatabaseLimiter)
		// Preserve the existing wire-update flags, including empty databases.
		resetQuotaLimiter(dbLimiter, databaseRates, len(collections) == 0)
		dbLimiter.GetChildren().Range(func(collectionID int64, _ *rlinternal.RateLimiterNode) bool {
			if _, exists := collections[collectionID]; !exists {
				dbLimiter.GetChildren().Remove(collectionID)
			}
			return true
		})
		for collectionID, partitionIDs := range collections {
			for rt := range collectionRates {
				// Flush has no collection-property override. Do not manufacture an
				// unsupported-rate error for every collection just to use its default.
				if rt == internalpb.RateType_DDLFlush {
					continue
				}
				value, err := q.getCollectionMaxLimit(rt, collectionID)
				if err != nil {
					value = Limit(quota.GetQuotaValue(internalpb.RateScope_Collection, rt, Params))
				}
				collectionRates[rt] = value
			}
			collectionLimiter := q.rateLimiter.GetOrCreateCollectionLimiters(dbID, collectionID,
				newDatabaseLimiter, newCollectionLimiter)
			resetQuotaLimiter(collectionLimiter, collectionRates, true)

			clear(livePartitions)
			if enablePartitionRateLimit {
				for _, partitionID := range partitionIDs {
					livePartitions[partitionID] = struct{}{}
					partitionLimiter := q.rateLimiter.GetOrCreatePartitionLimiters(dbID, collectionID, partitionID,
						newDatabaseLimiter, newCollectionLimiter, newPartitionLimiter)
					resetQuotaLimiter(partitionLimiter, partitionRates, true)
				}
			}
			collectionLimiter.GetChildren().Range(func(partitionID int64, _ *rlinternal.RateLimiterNode) bool {
				if _, exists := livePartitions[partitionID]; !exists {
					collectionLimiter.GetChildren().Remove(partitionID)
				}
				return true
			})
		}
	}
	return nil
}

// quotaRateValues reads each scope's defaults once per calculation round.
func quotaRateValues(scope internalpb.RateScope) map[internalpb.RateType]Limit {
	rates := make(map[internalpb.RateType]Limit)
	for rt := range getRateTypes(scope, allOps) {
		rates[rt] = Limit(quota.GetQuotaValue(scope, rt, Params))
	}
	return rates
}

// resetQuotaLimiter restores the calculation baseline without replacing nodes.
// This is not a reset of a Proxy's live admission/token-bucket state.
func resetQuotaLimiter(node *rlinternal.RateLimiterNode, rates map[internalpb.RateType]Limit, markFinite bool) {
	limiters := node.GetLimiters()
	limiters.Range(func(rt internalpb.RateType, _ *ratelimitutil.Limiter) bool {
		if _, exists := rates[rt]; !exists {
			limiters.Remove(rt)
		}
		return true
	})
	for rt, value := range rates {
		limiter, exists := limiters.Get(rt)
		if !exists {
			limiter = ratelimitutil.NewLimiter(value, 0)
			limiters.Insert(rt, limiter)
		} else if limiter.Limit() != value {
			limiter.SetLimit(value)
		}
		limiter.SetHasUpdated(markFinite && value != Inf)
	}
	states := node.GetQuotaStates()
	states.Range(func(state milvuspb.QuotaState, _ *rlinternal.QuotaStateInfo) bool {
		states.Remove(state)
		return true
	})
}

// getCollectionMaxLimit get limit value from collection's properties.
func (q *QuotaCenter) getCollectionMaxLimit(rt internalpb.RateType, collectionID int64) (ratelimitutil.Limit, error) {
	collectionProps := q.getCollectionLimitProperties(collectionID)
	switch rt {
	case internalpb.RateType_DMLInsert:
		return Limit(getCollectionRateLimitConfig(collectionProps, common.CollectionInsertRateMaxKey)), nil
	case internalpb.RateType_DMLDelete:
		return Limit(getCollectionRateLimitConfig(collectionProps, common.CollectionDeleteRateMaxKey)), nil
	case internalpb.RateType_DMLBulkLoad:
		return Limit(getCollectionRateLimitConfig(collectionProps, common.CollectionBulkLoadRateMaxKey)), nil
	case internalpb.RateType_DQLSearch:
		return Limit(getCollectionRateLimitConfig(collectionProps, common.CollectionSearchRateMaxKey)), nil
	case internalpb.RateType_DQLQuery:
		return Limit(getCollectionRateLimitConfig(collectionProps, common.CollectionQueryRateMaxKey)), nil
	default:
		return 0, merr.WrapErrServiceInternalMsg("unsupportd rate type:%s", rt.String())
	}
}

func (q *QuotaCenter) getCollectionLimitProperties(collection int64) map[string]string {
	if props, ok := q.collectionProps[collection]; ok || q.localQuota != nil {
		return props
	}

	var properties map[string]string
	var err error
	if reader, ok := q.meta.(quotaMetadataReader); ok {
		properties, err = reader.GetQuotaCollectionProperties(q.ctx, collection)
	} else {
		// Preserve compatibility with alternative metadata implementations.
		var collectionInfo *model.Collection
		collectionInfo, err = q.meta.GetCollectionByIDWithMaxTs(q.ctx, collection)
		if err == nil && len(collectionInfo.Properties) > 0 {
			properties = make(map[string]string, len(collectionInfo.Properties))
			for _, pair := range collectionInfo.Properties {
				properties[pair.GetKey()] = pair.GetValue()
			}
		}
	}
	if err != nil {
		mlog.RatedWarn(q.ctx, rate.Limit(10), "failed to get rate limit properties from collection meta",
			mlog.FieldCollectionID(collection),
			mlog.Err(err))
		return nil
	}

	q.collectionProps[collection] = properties

	return properties
}

// quotaMetadataReader avoids cloning collections and enumerating unused partition
// IDs. IMetaTable implementations without this optional projection retain the
// existing read path and semantics.
type quotaMetadataReader interface {
	GetQuotaCollectionProperties(context.Context, int64) (map[string]string, error)
	ListQuotaPartitions(context.Context, bool) map[int64]map[int64][]int64
}

func (q *QuotaCenter) quotaPartitionSnapshot(includePartitions bool) map[int64]map[int64][]int64 {
	if reader, ok := q.meta.(quotaMetadataReader); ok {
		return reader.ListQuotaPartitions(q.ctx, includePartitions)
	}
	return q.meta.ListAllAvailPartitions(q.ctx)
}

// checkDiskQuota checks if disk quota exceeded.
func (q *QuotaCenter) checkDiskQuota(denyWritingDBs map[int64]struct{}) error {
	if q.localQuota != nil {
		return q.checkLocalDiskQuota(denyWritingDBs)
	}
	q.diskMu.Lock()
	defer q.diskMu.Unlock()
	if !Params.QuotaConfig.DiskProtectionEnabled.GetAsBool() {
		return nil
	}
	if q.dataCoordMetrics == nil {
		return nil
	}

	// check disk quota of cluster level
	totalDiskQuota := Params.QuotaConfig.DiskQuota.GetAsFloat()
	total := q.dataCoordMetrics.TotalBinlogSize
	if float64(total) >= totalDiskQuota {
		mlog.RatedWarn(q.ctx, rate.Limit(10), "cluster disk quota exceeded", mlog.Int64("disk usage", total), mlog.Float64("disk quota", totalDiskQuota))
		err := q.forceDenyWriting(commonpb.ErrorCode_DiskQuotaExhausted, true, nil, nil, nil, "cluster disk quota exceeded")
		if err != nil {
			mlog.Warn(q.ctx, "fail to force deny writing", mlog.Err(err))
		}
		return err
	}

	// check disk quota of loaded collections
	totalLoadedDiskQuota := Params.QuotaConfig.LoadedDiskQuota.GetAsFloat()
	totalLoaded := 0.0
	for _, queryNodeMetrics := range q.queryNodeMetrics {
		// for streaming node, queryNodeMetrics.LoadedBinlogSize is always 0
		totalLoaded += float64(queryNodeMetrics.LoadedBinlogSize)
	}
	if totalLoaded >= totalLoadedDiskQuota {
		mlog.RatedWarn(q.ctx, rate.Limit(10), "cluster loaded disk quota exceeded", mlog.Float64("total loaded", totalLoaded), mlog.Float64("total loaded disk quota", totalLoadedDiskQuota))
		err := q.forceDenyWriting(commonpb.ErrorCode_DiskQuotaExhausted, true, nil, nil, nil, "cluster loaded disk quota exceeded")
		if err != nil {
			mlog.Warn(q.ctx, "fail to force deny writing", mlog.Err(err))
		}
		return err
	}

	collectionDiskQuota := Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat()
	dbSizeInfo := make(map[int64]int64)
	collections := make([]int64, 0)
	for collection, binlogSize := range q.dataCoordMetrics.CollectionBinlogSize {
		collectionProps := q.getCollectionLimitProperties(collection)
		colDiskQuota := getRateLimitConfig(collectionProps, common.CollectionDiskQuotaKey, collectionDiskQuota)
		if float64(binlogSize) >= colDiskQuota {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "collection disk quota exceeded",
				mlog.Int64("collection", collection),
				mlog.Int64("coll disk usage", binlogSize),
				mlog.Float64("coll disk quota", colDiskQuota))
			collections = append(collections, collection)
		}
		dbID, ok := q.collectionIDToDBID.Get(collection)
		if !ok {
			mlog.Warn(q.ctx, "cannot find db for collection", mlog.Int64("collection", collection))
			continue
		}

		// skip db that has already denied writing
		if denyWritingDBs != nil {
			if _, ok = denyWritingDBs[dbID]; ok {
				continue
			}
		}
		dbSizeInfo[dbID] += binlogSize
	}

	col2partitions := make(map[int64][]int64)
	partitionDiskQuota := Params.QuotaConfig.DiskQuotaPerPartition.GetAsFloat()
	for collection, partitions := range q.dataCoordMetrics.PartitionsBinlogSize {
		for partition, binlogSize := range partitions {
			if float64(binlogSize) >= partitionDiskQuota {
				mlog.RatedWarn(q.ctx, rate.Limit(10), "partition disk quota exceeded",
					mlog.Int64("collection", collection),
					mlog.Int64("partition", partition),
					mlog.Int64("part disk usage", binlogSize),
					mlog.Float64("part disk quota", partitionDiskQuota))
				col2partitions[collection] = append(col2partitions[collection], partition)
			}
		}
	}

	dbIDs := q.checkDBDiskQuota(dbSizeInfo)
	err := q.forceDenyWriting(commonpb.ErrorCode_DiskQuotaExhausted, false, dbIDs, collections, col2partitions, "disk quota exceeded")
	if err != nil {
		mlog.Warn(q.ctx, "fail to force deny writing", mlog.Err(err))
		return err
	}
	q.totalBinlogSize = total
	return nil
}

func (q *QuotaCenter) checkDBDiskQuota(dbSizeInfo map[int64]int64) []int64 {
	dbIDs := make([]int64, 0)
	appendIfExceeded := func(dbID, binlogSize int64, quota float64) {
		if float64(binlogSize) >= quota {
			mlog.RatedWarn(q.ctx, rate.Limit(10), "db disk quota exceeded",
				mlog.Int64("db", dbID),
				mlog.Int64("db disk usage", binlogSize),
				mlog.Float64("db disk quota", quota))
			dbIDs = append(dbIDs, dbID)
		}
	}

	//  DB properties take precedence over quota configuration for disk quota.
	for dbID, binlogSize := range dbSizeInfo {
		db, err := q.meta.GetDatabaseByID(q.ctx, dbID, typeutil.MaxTimestamp)
		if err == nil {
			if dbDiskQuotaStr := db.GetProperty(common.DatabaseDiskQuotaKey); dbDiskQuotaStr != "" {
				if dbDiskQuotaBytes, err := strconv.ParseFloat(dbDiskQuotaStr, 64); err == nil {
					dbDiskQuotaMB := dbDiskQuotaBytes * 1024 * 1024
					appendIfExceeded(dbID, binlogSize, dbDiskQuotaMB)
					continue
				} else {
					mlog.Warn(q.ctx, "invalid configuration for diskQuota.mb",
						mlog.String("config item", common.DatabaseDiskQuotaKey),
						mlog.String("config value", dbDiskQuotaStr))
				}
			}
		}
		appendIfExceeded(dbID, binlogSize, Params.QuotaConfig.DiskQuotaPerDB.GetAsFloat())
	}
	return dbIDs
}

func (q *QuotaCenter) toRequestLimiter(limiter *rlinternal.RateLimiterNode) *proxypb.Limiter {
	return q.toRequestLimiterForProxyCount(limiter, q.proxies.GetProxyCount())
}

func (q *QuotaCenter) toRequestLimiterForProxyCount(limiter *rlinternal.RateLimiterNode, proxyNum int) *proxypb.Limiter {
	var rates []*internalpb.Rate
	switch q.rateAllocateStrategy {
	case Average:
		if proxyNum == 0 {
			return nil
		}
		limiter.GetLimiters().Range(func(rt internalpb.RateType, limiter *ratelimitutil.Limiter) bool {
			if !limiter.HasUpdated() {
				return true
			}
			r := limiter.Limit()
			if r != Inf {
				rates = append(rates, &internalpb.Rate{Rt: rt, R: float64(r) / float64(proxyNum)})
			}
			return true
		})
	case ByRateWeight:
		// TODO: support ByRateWeight
	}

	size := limiter.GetQuotaStates().Len()
	states := make([]milvuspb.QuotaState, 0, size)
	codes := make([]commonpb.ErrorCode, 0, size)
	reasons := make([]string, 0, size)

	limiter.GetQuotaStates().Range(func(state milvuspb.QuotaState, stateInfo *rlinternal.QuotaStateInfo) bool {
		states = append(states, state)
		codes = append(codes, stateInfo.ErrorCode)
		reasons = append(reasons, stateInfo.Reason)
		return true
	})

	return &proxypb.Limiter{
		Rates:   rates,
		States:  states,
		Codes:   codes,
		Reasons: reasons,
	}
}

func (q *QuotaCenter) toRatesRequest() *proxypb.SetRatesRequest {
	return q.toRatesRequestForProxyCount(q.proxies.GetProxyCount())
}

func (q *QuotaCenter) toRatesRequestForProxyCount(proxyNum int) *proxypb.SetRatesRequest {
	clusterRateLimiter := q.rateLimiter.GetRootLimiters()
	toLimiter := func(node *rlinternal.RateLimiterNode) *proxypb.Limiter {
		return q.toRequestLimiterForProxyCount(node, proxyNum)
	}

	// collect db rate limit if clusterRateLimiter has database limiter children
	dbLimiters := make(map[int64]*proxypb.LimiterNode, clusterRateLimiter.GetChildren().Len())
	clusterRateLimiter.GetChildren().Range(func(dbID int64, dbRateLimiters *rlinternal.RateLimiterNode) bool {
		dbLimiter := toLimiter(dbRateLimiters)

		// collect collection rate limit if dbRateLimiters has collection limiter children
		collectionLimiters := make(map[int64]*proxypb.LimiterNode, dbRateLimiters.GetChildren().Len())
		dbRateLimiters.GetChildren().Range(func(collectionID int64, collectionRateLimiters *rlinternal.RateLimiterNode) bool {
			collectionLimiter := toLimiter(collectionRateLimiters)

			// collect partitions rate limit if collectionRateLimiters has partition limiter children
			var partitionLimiters map[int64]*proxypb.LimiterNode
			if count := collectionRateLimiters.GetChildren().Len(); count > 0 {
				partitionLimiters = make(map[int64]*proxypb.LimiterNode, count)
			}
			collectionRateLimiters.GetChildren().Range(func(partitionID int64, partitionRateLimiters *rlinternal.RateLimiterNode) bool {
				partitionLimiters[partitionID] = &proxypb.LimiterNode{
					Limiter: toLimiter(partitionRateLimiters),
				}
				return true
			})

			collectionLimiters[collectionID] = &proxypb.LimiterNode{
				Limiter:  collectionLimiter,
				Children: partitionLimiters,
			}
			return true
		})

		dbLimiters[dbID] = &proxypb.LimiterNode{
			Limiter:  dbLimiter,
			Children: collectionLimiters,
		}

		return true
	})

	clusterLimiter := &proxypb.LimiterNode{
		Limiter:  toLimiter(clusterRateLimiter),
		Children: dbLimiters,
	}

	timestamp := tsoutil.ComposeTSByTime(time.Now())
	return &proxypb.SetRatesRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgID(int64(timestamp)),
			commonpbutil.WithTimeStamp(timestamp),
		),
		Rates:       []*proxypb.CollectionRate{},
		RootLimiter: clusterLimiter,
	}
}

// sendRatesToProxy notifies Proxies to set rates for different rate types.
func (q *QuotaCenter) sendRatesToProxy() error {
	if q.versionedRates {
		publishErr := q.publishQuotaRules()
		return multierr.Append(publishErr, q.reconcilePublishedRates())
	}
	ctx, cancel := context.WithTimeout(context.Background(), SetRatesTimeout)
	defer cancel()
	local := q.localQuota
	if local == nil {
		return q.proxies.SetRates(ctx, q.toRatesRequest())
	}
	req := q.toRatesRequestForProxyCount(local.calculationProxyCount)
	if err := q.validateLocalQuotaInputs(); err != nil {
		return err
	}
	err := q.proxies.SetRates(ctx, req)
	// Full requests are rebuilt every round. Transport failure requires
	// another send, but does not invalidate completed calculations.
	local.proxyCount = local.calculationProxyCount
	local.dirty = make(map[int64]bool)
	local.deleted = make(map[quotasync.Key]bool)
	return err
}

// recordMetrics records metrics of quota states.
func (q *QuotaCenter) recordMetrics() {
	if q.localQuota != nil {
		q.recordLocalQuotaMetrics()
		return
	}
	metrics.RootCoordQuotaStates.Reset()
	dbIDs := make(map[int64]string, q.dbs.Len())
	collectionIDs := make(map[int64]string, q.collections.Len())
	q.dbs.Range(func(name string, id int64) bool {
		dbIDs[id] = name
		return true
	})
	q.collections.Range(func(name string, id int64) bool {
		_, collectionName := SplitCollectionKey(name)
		collectionIDs[id] = collectionName
		return true
	})

	rlinternal.TraverseRateLimiterTree(q.rateLimiter.GetRootLimiters(), nil,
		func(node *rlinternal.RateLimiterNode, state milvuspb.QuotaState, errCode commonpb.ErrorCode, reason string) bool {
			if errCode == commonpb.ErrorCode_MemoryQuotaExhausted ||
				errCode == commonpb.ErrorCode_DiskQuotaExhausted ||
				errCode == commonpb.ErrorCode_TimeTickLongDelay {
				var name string
				switch node.Level() {
				case internalpb.RateScope_Cluster:
					name = "cluster"
				case internalpb.RateScope_Database:
					name = "db_" + dbIDs[node.GetID()]
				case internalpb.RateScope_Collection:
					collectionID := node.GetID()
					if collectionName, ok := collectionIDs[collectionID]; ok {
						name = "collection_" + collectionName
					} else {
						name = "collection_id_" + strconv.FormatInt(collectionID, 10)
					}
				default:
					return false
				}
				metrics.RootCoordQuotaStates.WithLabelValues(errCode.String(), name).Set(1.0)
				metrics.RootCoordForceDenyWritingCounter.Inc()
				return false
			}
			return true
		})
}

func (q *QuotaCenter) diskAllowance(collection UniqueID) float64 {
	q.diskMu.Lock()
	defer q.diskMu.Unlock()
	if !Params.QuotaConfig.DiskProtectionEnabled.GetAsBool() {
		return math.MaxInt64
	}
	if q.dataCoordMetrics == nil {
		return math.MaxInt64
	}
	totalDiskQuota := Params.QuotaConfig.DiskQuota.GetAsFloat()
	colDiskQuota := Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat()
	allowance := math.Min(totalDiskQuota, colDiskQuota)
	if binlogSize, ok := q.dataCoordMetrics.CollectionBinlogSize[collection]; ok {
		allowance = math.Min(allowance, colDiskQuota-float64(binlogSize))
	}
	allowance = math.Min(allowance, totalDiskQuota-float64(q.totalBinlogSize))
	return allowance
}

// GetDatabaseLimiters returns the rate limiter node for a specific database
func (q *QuotaCenter) GetDatabaseLimiters(dbID int64) *rlinternal.RateLimiterNode {
	return q.rateLimiter.GetDatabaseLimiters(dbID)
}

func (q *QuotaCenter) getQuotaMetrics(ctx context.Context) *internalpb.GetQuotaMetricsResponse {
	// Proxy throughput and queue metrics are only used by this diagnostic API.
	proxyCtx, cancel := context.WithTimeout(ctx, GetMetricsTimeout)
	proxies, err := getProxyMetrics(proxyCtx, q.proxies)
	cancel()
	if err != nil {
		mlog.Warn(ctx, "failed to collect Proxy quota metrics", mlog.Err(err))
	}
	proxyMetrics := make(map[UniqueID]*metricsinfo.ProxyQuotaMetrics, len(proxies))
	for _, proxy := range proxies {
		if proxy.QuotaMetrics != nil {
			proxyMetrics[proxy.ID] = proxy.QuotaMetrics
		}
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	quotaCenterMetrics := &metricsinfo.QuotaCenterMetrics{
		QueryNodeMetrics: q.queryNodeMetrics,
		DataNodeMetrics:  q.dataNodeMetrics,
		ProxyMetrics:     proxyMetrics,
		DataCoordMetrics: q.dataCoordMetrics,
	}

	responseString, err := metricsinfo.MarshalComponentInfos(quotaCenterMetrics)
	if err != nil {
		mlog.Warn(q.ctx, "failed to marshal quota center metrics", mlog.Err(err))
		return &internalpb.GetQuotaMetricsResponse{
			Status: merr.Status(err),
		}
	}
	return &internalpb.GetQuotaMetricsResponse{
		Status:      merr.Status(nil),
		MetricsInfo: responseString,
	}
}
